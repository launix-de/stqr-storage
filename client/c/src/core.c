/* SPDX-License-Identifier: GPL-3.0-only */
#include "port.h"
#include "encrypted.c"
#define SQ_CHUNK (1U << 20)
#define SQ_WIRE (16U << 20)
#define SQ_CHANNEL_LIMIT 32
#define SQ_PREFIX_LIMIT 32
#define SQ_FENCE_LIMIT (SQ_CHANNEL_LIMIT * (SQ_PREFIX_LIMIT + 1))
struct buf { stqr_u8 *p; size_t n, cap, pos; int err; };
/* Partial frames belong to a socket incarnation, never mutable active owner. */
struct sq_receive {
    struct buf message;
    stqr_u8 header[10], control[125];
    size_t have, need, remaining, control_have;
    unsigned opcode, fin, fragmented, controls;
    int body, started;
    stqr_u64 progressed;
};
struct sq_prefix { struct sq_prefix *next; stqr_commit_mark mark; };
#define SQ_BINDING_BUCKETS 256
struct sq_channel {
    struct sq_channel *next;
    struct stqr_socket *socket;
    struct sq_receive receive;
    char host[256], authority[272];
    unsigned port;
    stqr_id runtime, node, cluster, process_boot, write_epoch;
    int write_epoch_resumed;
    stqr_id socket_id, drained;
    stqr_u64 capabilities, used, submitted, scope_session, owner_id;
    stqr_commit_mark pending, synced, detached;
    struct sq_prefix *detached_extra; unsigned detached_count;
    int lost;
    int receive_error; /* Retained until this owner has a new live socket. */
    unsigned reply_waiters;
};
struct sq_binding { struct sq_binding *next, *retire_next, **retire_prev; stqr_id id; struct sq_channel *channel; stqr_u64 scope_session; int invalidate, pending, invalidated, exclusive; stqr_object_id object; stqr_u64 grant; };
struct sq_route {
    struct sq_route *child[2];
    char endpoint[512];
    stqr_u64 revision, epoch;
    stqr_id runtime;
};
struct sq_async;
struct sq_unknown;
struct sq_append_attempt {struct sq_append_attempt *next;stqr_id request_id;};
struct async_sync_group;
struct stqr_client {
    stqr_u8 *send_buffer;
    size_t send_capacity;
    unsigned closing,breaking;
    struct sq_async *async[64];
    struct async_sync_group *sync_waiting;
    unsigned sync_progressing;
    struct sq_route *routes;
    unsigned async_count;
    struct sq_unknown *unknown;
    struct sq_append_attempt *append_attempts;
    unsigned unknown_count;size_t unknown_bytes,mutation_bytes;
    stqr_u64 async_sequence;
    void (*readable)(void *);
    void *readable_arg;
    struct stqr_socket *socket;
    struct sq_receive receive; /* Before ensure_channel transfers bootstrap state. */
    char host[256], authority[272];
    char *authorization;
    struct sq_bucket_crypto crypto;
    struct {
        void *wire;
        size_t length;
        stqr_object_id object;
        stqr_id bucket;
        stqr_u64 session;
    } observation;
    int encrypted, encryption_ready, crypto_internal, crypto_retry_depth;
    stqr_id crypto_retry_original;
    char format[256];
 char bucket_selector[261];
    size_t authorization_len;
    unsigned port, timeout;
    stqr_id bucket, runtime, scope_client;
    stqr_id node, cluster, process_boot, write_epoch;
    int write_epoch_resumed;
    stqr_id socket_id, drained;
    stqr_u64 scope_sequence, scope_session, owner_sequence;
    stqr_request_owner completing_owner, failed_owner;
    int status, accepted_visibility, nonblocking_owners;
    stqr_u64 capabilities;
    stqr_update_handler update;
    void *update_arg;
    stqr_commit_mark pending_mark, synced_mark, detached_mark;
    struct sq_prefix *detached_extra; unsigned detached_count;
    int durability_lost;
    char redirect[512];
    stqr_object_id query;
    int query_valid;
    stqr_u64 redirect_revision, redirect_epoch;
    stqr_id redirect_runtime;
    struct sq_channel *channels, *active;
    struct sq_binding *bindings[SQ_BINDING_BUCKETS];
    struct sq_binding *retiring;
    unsigned retire_draining;
    unsigned channel_count;
    stqr_u64 channel_clock;
};
/* Until a native operation has an explicit decrypt/reencrypt path, refuse it.
 * Encryption of the object address alone must never expose its plaintext
 * payload or return ciphertext as application data. */
static int encrypted_object_wire_forbidden(const stqr_client *c, unsigned op) {
    return c && c->encrypted && !c->crypto_internal &&
           ((op>=0x100 && op<=0x108) || op==0x110 ||
                                  op==0x123||op==0x124||op==0x125);
}
static int accepted_visibility_enabled(stqr_client *c) {
    stqr_u64 required=STQR_CAP_CONNECTION_SYNC|STQR_CAP_DURABILITY;
    return c->accepted_visibility && (c->capabilities&required)==required;
}
/* A filesystem's accepted session may regain live visibility after a restart
 * even when an older prefix has unknown persistence. Keep that uncertainty
 * latched for explicit Sync; never extend this exception to durable operations
 * or a generic C connection which did not opt into the filesystem mode. */
static int unknown_visibility_allowed(stqr_client *);
static int unknown_blocks(stqr_client *);
static int unknown_channel_pending(stqr_client *,struct sq_channel *);
static void unknown_drop_all(stqr_client *);
static int accepted_visibility_after_loss(stqr_client *c,unsigned op,int mutation) {
    (void)op;
    return accepted_visibility_enabled(c) && mutation>1 && unknown_visibility_allowed(c);
}
static void async_fail(stqr_client *, struct sq_channel *, int);
static int async_channel_pending(stqr_client *, struct sq_channel *);
static int async_connection_sync_cut(stqr_client *,stqr_completion,void *,stqr_u64,int,stqr_u64);
static void async_sync_progress(stqr_client *);
static void async_sync_cancel_all(stqr_client *,int);
static void async_sync_reconnect_failure(stqr_client *,struct sq_channel *,int);
static void async_arm_deadline(stqr_client *);
static unsigned async_retry_wait(stqr_client *,unsigned);
static int async_retry_progress(stqr_client *);
static void route_free(struct sq_route *r) {
    if (!r) return;
    route_free(r->child[0]); route_free(r->child[1]); sq_free(r);
}
static int zero(const void *v, size_t n) {
    const stqr_u8 *p = v;
    while (n--) if (*p++) return 0;
    return 1;
}
/* Known ACK prefixes are boot-qualified facts, not unknown writes. Retain a
 * bounded set per owner across repeated reconnects; only an explicit sync may
 * request proof. Exceeding RAM bounds fails closed instead of losing a prefix.
 * The scalar first entry keeps the common one-incarnation path allocation-free.
 */
static int prefix_contains(stqr_commit_mark first,struct sq_prefix *extra,const stqr_u8 boot[16]) {
    if(first.sequence&&!memcmp(first.boot.bytes,boot,16))return 1;
    for(;extra;extra=extra->next)if(!memcmp(extra->mark.boot.bytes,boot,16))return 1;
    return 0;
}
static int prefix_retain(stqr_commit_mark *first,struct sq_prefix **extra,unsigned *count,const stqr_commit_mark *mark) {
    struct sq_prefix *p;
    if(!mark->sequence)return 0;
    if(!first->sequence){*first=*mark;return 0;}
    if(!memcmp(first->boot.bytes,mark->boot.bytes,16)){if(first->sequence<mark->sequence)*first=*mark;return 0;}
    for(p=*extra;p;p=p->next)if(!memcmp(p->mark.boot.bytes,mark->boot.bytes,16)){
        if(p->mark.sequence<mark->sequence)p->mark=*mark;
        return 0;
    }
    if(*count>=SQ_PREFIX_LIMIT-1)return -ENOSPC;
    p=sq_alloc(sizeof(*p));if(!p)return -ENOMEM;
    p->mark=*mark;p->next=*extra;*extra=p;(*count)++;return 0;
}
static void prefix_retire(stqr_commit_mark *first,struct sq_prefix **extra,unsigned *count,const stqr_commit_mark *mark) {
    if(first->sequence&&!memcmp(first->boot.bytes,mark->boot.bytes,16)&&first->sequence<=mark->sequence){
        if(*extra){struct sq_prefix *p=*extra;*first=p->mark;*extra=p->next;(*count)--;sq_free(p);}
        else memset(first,0,sizeof(*first));
    }
    struct sq_prefix **at=extra;
    while(*at){struct sq_prefix *p=*at;
        if(!memcmp(p->mark.boot.bytes,mark->boot.bytes,16)&&p->mark.sequence<=mark->sequence){*at=p->next;(*count)--;sq_free(p);}
        else at=&p->next;
    }
}
static void prefix_drop(struct sq_prefix *p) {while(p){struct sq_prefix *next=p->next;sq_free(p);p=next;}}
static void drop(struct buf *b) { sq_free(b->p); memset(b, 0, sizeof(*b)); }
static void receive_drop(struct sq_receive *r, struct stqr_socket *socket) {
    if(socket)sq_receive_deadline(socket,0);
    drop(&r->message);memset(r,0,sizeof(*r));
}
static struct sq_receive *receive_state(stqr_client *c) { return c->active?&c->active->receive:&c->receive; }
static void put(struct buf *b, const void *p, size_t n) {
    size_t cap;
    void *next;
    if (b->err) return;
    if (n > SQ_WIRE || b->n > SQ_WIRE - n || (n && !p)) { b->err = -E2BIG; return; }
    if (b->n + n > b->cap) {
        cap = b->cap ? b->cap : 128;
        while (cap < b->n + n) cap *= 2;
        next = sq_alloc(cap);
        if (!next) { b->err = -ENOMEM; return; }
        if (b->n) memcpy(next, b->p, b->n);
        sq_free(b->p); b->p = next; b->cap = cap;
    }
    if (n) memcpy(b->p + b->n, p, n);
    b->n += n;
}
static void number(struct buf *b, stqr_u64 n, unsigned bytes) {
    stqr_u8 p[8]; unsigned i;
    for (i = 0; i < bytes; i++) { p[i] = (stqr_u8)n; n >>= 8; }
    put(b, p, bytes);
}
static void varint(struct buf *b, stqr_u64 n) {
    stqr_u8 p;
    do { p = n & 127; n >>= 7; if (n) p |= 128; put(b, &p, 1); } while (n);
}
static void blob(struct buf *b, const void *p, size_t n) { varint(b, n); put(b, p, n); }
static const stqr_u8 *take(struct buf *b, size_t n) {
    const stqr_u8 *p;
    if (b->err) return NULL;
    if (b->pos > b->n || n > b->n - b->pos) { b->err = -EPROTO; return NULL; }
    p = b->p + b->pos; b->pos += n; return p;
}
static stqr_u64 readnum(struct buf *b, unsigned n) {
    const stqr_u8 *p = take(b, n);
    stqr_u64 v = 0;
    if (p) while (n) v = (v << 8) | p[--n];
    return v;
}
static int boolean(struct buf *b) {
    stqr_u64 v = readnum(b, 1);
    if (v > 1) b->err = -EPROTO;
    return (int)v;
}
static stqr_u64 readvar(struct buf *b) {
    stqr_u64 v = 0; unsigned i;
    for (i = 0; i < 10; i++) {
        unsigned x = (unsigned)readnum(b, 1);
        if (b->err || (i == 9 && x > 1)) break;
        v |= (stqr_u64)(x & 127) << (7 * i);
        if (!(x & 128)) {
            if (i && !x) break;
            return v;
        }
    }
    b->err = -EPROTO; return 0;
}
static const stqr_u8 *readblob(struct buf *b, size_t *n) {
    stqr_u64 len = readvar(b);
    if (len > SQ_WIRE) { b->err = -EPROTO; len = 0; }
    *n = (size_t)len;
    return take(b, *n);
}
static int done(struct buf *b) { return b->err ? b->err : b->pos == b->n ? 0 : -EPROTO; }
static int unhex(const char *s, void *out, size_t n) {
    stqr_u8 *p = out; size_t i;
    if (!s || !out || strlen(s) != n * 2) return -EINVAL;
    for (i = 0; i < n; i++) {
        unsigned a = (unsigned char)s[i*2], b = (unsigned char)s[i*2+1];
        a = a >= '0' && a <= '9' ? a-'0' : (a|32) >= 'a' && (a|32) <= 'f' ? (a|32)-'a'+10 : 256;
        b = b >= '0' && b <= '9' ? b-'0' : (b|32) >= 'a' && (b|32) <= 'f' ? (b|32)-'a'+10 : 256;
        if (a > 15 || b > 15) { memset(out, 0, n); return -EINVAL; }
        p[i] = (stqr_u8)(a*16+b);
    }
    return 0;
}
int stqr_parse_id(const char *s, stqr_id *id) { return unhex(s, id, 16); }
int stqr_parse_object_id(const char *s, stqr_object_id *id) { return unhex(s, id, 32); }
int stqr_request_id(stqr_id *id) { return id ? sq_random(id, sizeof(*id)) : -EINVAL; }
void stqr_free(void *p) { sq_free(p); }
int stqr_status(const stqr_client *c) { return c ? c->status : 0; }
static void hex(const stqr_u8 *p, size_t n, char *out) {
    const char *alphabet = "0123456789abcdef";
    while (n--) { *out++ = alphabet[*p >> 4]; *out++ = alphabet[*p++ & 15]; }
    *out = 0;
}
static void base64(const stqr_u8 *in, size_t n, char *out) {
    static const char abc[] = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    size_t i;
    for (i = 0; i < n; i += 3) {
        unsigned v = (unsigned)in[i] << 16;
        if (i+1 < n) v |= (unsigned)in[i+1] << 8;
        if (i+2 < n) v |= in[i+2];
        *out++ = abc[v >> 18]; *out++ = abc[(v >> 12) & 63];
        *out++ = i+1 < n ? abc[(v >> 6) & 63] : '=';
        *out++ = i+2 < n ? abc[v & 63] : '=';
    }
    *out = 0;
}
static int samecase(const char *a, const char *b) {
    while (*a && *b) { unsigned x = (unsigned char)*a++, y = (unsigned char)*b++;
        if (x >= 'A' && x <= 'Z') x += 32;
        if (y >= 'A' && y <= 'Z') y += 32;
        if (x != y) return 0;
    }
    return !*a && !*b;
}
static int contains_token(char *s, const char *token) {
    char *end;
    while (*s) {
        while (*s == ' ' || *s == '\t' || *s == ',') s++;
        end = s; while (*end && *end != ',') end++;
        if (*end) *end++ = 0;
        { char *tail = s + strlen(s); while (tail > s && (tail[-1] == ' ' || tail[-1] == '\t')) *--tail = 0; }
        if (samecase(s, token)) return 1;
        s = end;
    }
    return 0;
}
static int status_errno(int s) {
    switch (s) {
    case 400: return -EINVAL;
    case 401: case 403: return -EACCES;
    case 404: return -ENOENT;
    case 409: case 423: return -EBUSY;
    case 410: return -ESTALE;
    case 412: return -EAGAIN;
    case 413: return -E2BIG;
    case 501: return -EOPNOTSUPP;
    case 507: return -ENOSPC;
    case 503: return -EHOSTUNREACH;
    default: return -EREMOTEIO;
    }
}
static int parse_url(stqr_client *c, const char *url) {
    const char *start, *end, *colon = NULL, *p;
    size_t n, hostlen;
    if (!url) return -EINVAL;
    if (!strncmp(url, "http://", 7)) start = url+7;
    else if (!strncmp(url, "ws://", 5)) start = url+5;
    else return -EINVAL;
    end = strchr(start, '/'); if (!end) end = start+strlen(start);
    if (*end && strcmp(end, "/") && strcmp(end, "/api/ws")) return -EINVAL;
    n = (size_t)(end-start);
    if (!n || n >= sizeof(c->authority)) return -EINVAL;
    for (p = start; p < end; p++) if ((unsigned char)*p <= 32 || *p == '@' || *p == '?' || *p == '#') return -EINVAL;
    memcpy(c->authority, start, n); c->authority[n] = 0;
    if (*start == '[') {
        const char *close = memchr(start, ']', n);
        if (!close || close == start+1 || (close+1 < end && close[1] != ':')) return -EINVAL;
        hostlen = (size_t)(close-start-1); start++;
        if (close+1 < end) colon = close+1;
    } else {
        colon = memchr(start, ':', n);
        hostlen = colon ? (size_t)(colon-start) : n;
    }
    if (!hostlen || hostlen >= sizeof(c->host)) return -EINVAL;
    memcpy(c->host, start, hostlen); c->host[hostlen] = 0;
    c->port = 80;
    if (colon) {
        unsigned port = 0;
        for (p = colon+1; p < end; p++) { if (*p < '0' || *p > '9' || port > 6553) return -EINVAL; port = port*10 + *p-'0'; }
        if (p == colon+1 || !port || port > 65535) return -EINVAL;
        c->port = port;
    }
    return 0;
}
/* Logical bucket clients retain authenticated sessions per endpoint. Switching
 * owners is not a disconnect: subscriptions on the previous owner stay live.
 * Only real loss/explicit reconnect/eviction invalidates their cache coverage.
 * All helpers run under the public client's existing serialization contract. */
static int reconnect_active(stqr_client *);
static int sync_active(stqr_client *);
static void broken(stqr_client *);
static void broken_error(stqr_client *,int);
static void save_channel(stqr_client *c) {
    struct sq_channel *s=c->active;
    if (!s) return;
    s->socket=c->socket; memcpy(s->host,c->host,sizeof(s->host));
    memcpy(s->authority,c->authority,sizeof(s->authority)); s->port=c->port;
    s->node=c->node;s->cluster=c->cluster;s->process_boot=c->process_boot;s->write_epoch=c->write_epoch;s->write_epoch_resumed=c->write_epoch_resumed;
    s->socket_id=c->socket_id;s->drained=c->drained;
    s->runtime=c->runtime; s->capabilities=c->capabilities; s->scope_session=c->scope_session;
    s->pending=c->pending_mark; s->synced=c->synced_mark; s->detached=c->detached_mark; s->detached_extra=c->detached_extra; s->detached_count=c->detached_count; s->lost=c->durability_lost;
}
static void drop_send_buffer(stqr_client *c) {
    if (c->send_buffer) sq_secret_free(c->send_buffer,c->send_capacity);
    c->send_buffer=NULL;
    c->send_capacity=0;
}
static void load_channel(stqr_client *c,struct sq_channel *s) {
    if (s->socket!=c->socket || s->scope_session!=c->scope_session) drop_send_buffer(c);
    c->active=s; c->socket=s->socket; memcpy(c->host,s->host,sizeof(c->host));
    memcpy(c->authority,s->authority,sizeof(c->authority)); c->port=s->port;
    c->node=s->node;c->cluster=s->cluster;c->process_boot=s->process_boot;c->write_epoch=s->write_epoch;c->write_epoch_resumed=s->write_epoch_resumed;
    c->socket_id=s->socket_id;c->drained=s->drained;
    c->runtime=s->runtime; c->capabilities=s->capabilities; c->scope_session=s->scope_session;
    c->pending_mark=s->pending; c->synced_mark=s->synced; c->detached_mark=s->detached; c->detached_extra=s->detached_extra; c->detached_count=s->detached_count; c->durability_lost=s->lost;
    s->used=++c->channel_clock;
}
static int ensure_channel(stqr_client *c) {
    struct sq_channel *s;
    if (c->active) return 0;
    s=sq_alloc(sizeof(*s)); if (!s) return -ENOMEM;
    c->channels=c->active=s; c->channel_count=1; s->receive=c->receive;memset(&c->receive,0,sizeof(c->receive));save_channel(c);
    s->used=++c->channel_clock; return 0;
}
/* Owner channels and subscription descriptors are process-local RAM only.
 * Hash by subscription ID; list traversal is reserved for channel teardown. */
static unsigned binding_bucket(stqr_id id) {
    stqr_u32 h=2166136261U;
    for (unsigned i=0;i<16;i++) h=(h^id.bytes[i])*16777619U;
    return h & (SQ_BINDING_BUCKETS-1);
}
static struct sq_binding **binding_slot(stqr_client *c,stqr_id id) {
    struct sq_binding **p=&c->bindings[binding_bucket(id)];
    while (*p && memcmp((*p)->id.bytes,id.bytes,16)) p=&(*p)->next;
    return p;
}
/* A definitely unsent retirement still owns its server subscription. Reuse
 * its binding as an intrusive pending node; never allocate a tombstone/history.
 * Both indexes are unlinked together on emission or actual owner teardown. */
/* Same-client, same live subscription-owner socket; capabilities from an
 * unrelated active owner cannot certify ordering for this descriptor. */
int stqr_subscription_ordered(stqr_client *c,stqr_id sid) {
    struct sq_binding *b;struct sq_channel *owner;stqr_u64 caps,session;
    if(!c || !(b=*binding_slot(c,sid)) || b->retire_prev || !(owner=b->channel))return 0;
    caps=owner==c->active?c->capabilities:owner->capabilities;
    session=owner==c->active?c->scope_session:owner->scope_session;
    return (owner==c->active?c->socket:owner->socket) && session && b->scope_session==session &&
           (caps&STQR_CAP_ORDERED_MUTATION_PUSH)!=0 && !zero(c->scope_client.bytes,16);
}
int stqr_subscription_scope_matches(stqr_client *c,stqr_id sid,const stqr_transport_scope *scope) {
    struct sq_binding *b;
    if(!scope || !scope->session || !stqr_subscription_ordered(c,sid) ||
       memcmp(scope->client.bytes,c->scope_client.bytes,16))return 0;
    b=*binding_slot(c,sid);
    return b->scope_session==scope->session;
}
static void unlink_binding(stqr_client *c,struct sq_binding **at) {
    struct sq_binding *b=*at;(void)c;
    *at=b->next;
    if(b->retire_prev){*b->retire_prev=b->retire_next;if(b->retire_next)b->retire_next->retire_prev=b->retire_prev;}
    sq_free(b);
}
static void forget_bindings(stqr_client *c,struct sq_channel *channel) {
    for (unsigned i=0;i<SQ_BINDING_BUCKETS;i++) {
        struct sq_binding **p=&c->bindings[i];
        while (*p) {
            struct sq_binding *b=*p;
            if (!channel || b->channel==channel) unlink_binding(c,p);
            else p=&b->next;
        }
    }
}
static int drain_retirements(stqr_client *,int *);
static int any_lost(stqr_client *c) {
    struct sq_channel *s;
    if (c->durability_lost) return 1;
    for (s=c->channels;s;s=s->next) if (s!=c->active && s->lost) return 1;
    return unknown_blocks(c);
}
static int select_endpoint_mode(stqr_client *c,const char *endpoint,int connect) {
    stqr_client *parsed=sq_alloc(sizeof(*parsed));
    struct sq_channel *s,*original;
    int err;
    if (!parsed) return -ENOMEM;
    err=parse_url(parsed,endpoint); if (err) goto out;
    err=ensure_channel(c); if (err) goto out;
    save_channel(c); original=c->active;
    for (s=c->channels;s;s=s->next) if (!strcmp(s->authority,parsed->authority)) break;
    if (!s) {
        if (c->channel_count>=SQ_CHANNEL_LIMIT) {
            struct sq_channel *candidate;
            for (candidate=c->channels;candidate;candidate=candidate->next)
                if (candidate!=original && !candidate->reply_waiters && !candidate->pending.sequence && !candidate->detached.sequence && !candidate->lost && !async_channel_pending(c,candidate) && !unknown_channel_pending(c,candidate) && (!s || candidate->used<s->used)) s=candidate;
            if (!s) { err=-ENOSPC; goto out; }
            /* A channel limit is backpressure, never permission to request
             * persistence. Retain dirty owners until an explicit caller fence. */
            load_channel(c,s);
            broken(c); save_channel(c); load_channel(c,original);
            struct sq_channel *next=s->next; memset(s,0,sizeof(*s)); s->next=next;
        } else {
            s=sq_alloc(sizeof(*s)); if (!s) { err=-ENOMEM; goto out; }
            s->next=c->channels; c->channels=s; c->channel_count++;
        }
        memcpy(s->host,parsed->host,sizeof(s->host));
        memcpy(s->authority,parsed->authority,sizeof(s->authority)); s->port=parsed->port;
    }
    load_channel(c,s);
    err=c->socket||!connect?0:reconnect_active(c);
out:
    sq_free(parsed); return err;
}
static int select_endpoint(stqr_client *c,const char *endpoint) {
    int err=select_endpoint_mode(c,endpoint,!c->nonblocking_owners);
    if(!err&&c->nonblocking_owners&&!c->socket){stqr_current_owner(c,&c->failed_owner);return -ENOTCONN;}
    return err;
}
static void disconnect_channels(stqr_client *c) {
    sq_free(c->observation.wire);
    c->observation.wire=NULL;
    struct sq_channel *s;
    int notify=0;
    if (!c->channels) { broken(c); return; }
    c->breaking++;
    save_channel(c);
    for (s=c->channels;s;s=s->next) {
        notify|=s->socket!=NULL; async_fail(c,s,-ECONNRESET); if(s==c->active)save_channel(c); receive_drop(&s->receive,s->socket);sq_disconnect(s->socket); s->socket=NULL;
        /* A global reconnect only replaces its seed/lease owner. Keep a
         * failed-owner notification for other unproved accepted prefixes. */
        s->receive_error=!c->closing&&(s->pending.sequence||s->detached.sequence)?-ENOTCONN:0;
    }
    drop_send_buffer(c);
    receive_drop(&c->receive,NULL);
    c->socket=NULL; forget_bindings(c,NULL);
    c->breaking--;
    if (notify && c->update) c->update(c->update_arg,NULL);
}
static int challenge_proof(stqr_client *c, char *proof, size_t proof_cap) {
    struct stqr_socket *challenge_socket = NULL;
    char query[3*129+1], message[256];
    char *request = NULL, *response = NULL;
    char nonce[65], *salt_field, *nonce_field, *body, *colon;
    stqr_u8 salt[16], signature[64];
    size_t username_len, q = 0, n = 0, message_len;
    int err = -EPROTO;
    static const char prefix[] = "challenge=STQR auth v1";
    static const char digits[] = "0123456789ABCDEF";
    colon = strchr(c->authorization, ':');
    if (!colon) return -EINVAL;
    username_len = (size_t)(colon - c->authorization);
    if (!username_len || username_len > 128) return -EINVAL;
    for (size_t i = 0; i < username_len; i++) {
        unsigned char ch = (unsigned char)c->authorization[i];
        if ((ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') ||
            (ch >= '0' && ch <= '9') || ch == '-' || ch == '_' || ch == '.' || ch == '~')
            query[q++] = (char)ch;
        else { query[q++] = '%'; query[q++] = digits[ch >> 4]; query[q++] = digits[ch & 15]; }
    }
    query[q] = 0;
    request = sq_alloc(768); response = sq_alloc(2048);
    if (!request || !response) { err = -ENOMEM; goto out; }
    n = (size_t)snprintf(request, 768,
        "GET /api/auth/challenge?username=%s HTTP/1.1\r\nHost: %s\r\nConnection: close\r\n\r\n",
        query, c->authority);
    if (n >= 768) { err = -E2BIG; goto out; }
    if ((err = sq_connect(&challenge_socket, c->host, c->port, c->timeout))) goto out;
    if ((err = sq_send(challenge_socket, request, n))) goto out;
    for (n = 0; n < 2047; n++) {
        err = sq_recv(challenge_socket, response+n, 1);
        if (err) break;
    }
    if (err != -ECONNRESET || !n || n == 2047) { err = err ? err : -E2BIG; goto out; }
    response[n] = 0;
    if (strncmp(response, "HTTP/1.1 ", 9) || n < 12) { err = -EPROTO; goto out; }
    if (memcmp(response+9, "200", 3)) {
        err = response[9] >= '4' && response[9] <= '5' ?
            status_errno((response[9]-'0')*100+(response[10]-'0')*10+response[11]-'0') : -EPROTO;
        goto out;
    }
    body = strstr(response, "\r\n\r\n");
    if (!body) { err = -EPROTO; goto out; }
    body += 4;
    salt_field = strstr(body, "\"salt\":\"");
    nonce_field = strstr(body, "\"nonce\":\"");
    if (!salt_field || !nonce_field) { err = -EPROTO; goto out; }
    salt_field += 8; nonce_field += 9;
    if (strlen(salt_field) < 33 || salt_field[32] != '"' ||
        strlen(nonce_field) < 65 || nonce_field[64] != '"') { err = -EPROTO; goto out; }
    salt_field[32] = 0;
    memcpy(nonce, nonce_field, 64); nonce[64] = 0;
    if (unhex(salt_field, salt, 16)) { err = -EPROTO; goto out; }
    for (size_t i = 0; i < 64; i++)
        if (!((nonce[i] >= '0' && nonce[i] <= '9') || (nonce[i] >= 'a' && nonce[i] <= 'f'))) {
            err = -EPROTO; goto out;
        }
    message_len = sizeof(prefix) + username_len + 1 + 64;
    memcpy(message, prefix, sizeof(prefix));
    memcpy(message+sizeof(prefix), c->authorization, username_len);
    message[sizeof(prefix)+username_len] = 0;
    memcpy(message+sizeof(prefix)+username_len+1, nonce, 64);
    if ((err = sq_auth_sign(colon+1, salt, message, message_len, signature))) goto out;
    if (proof_cap < username_len+1+64+1+128+1) { err = -E2BIG; goto out; }
    memcpy(proof, c->authorization, username_len);
    proof[username_len] = ':';
    memcpy(proof+username_len+1, nonce, 64);
    proof[username_len+65] = ':';
    hex(signature, 64, proof+username_len+66);
    err = 0;
out:
    sq_disconnect(challenge_socket);
    sq_secret_free(request, 768);
    sq_free(response);
    memset(signature, 0, sizeof(signature));
    memset(message, 0, sizeof(message));
    return err;
}
static int handshake(stqr_client *c) {
    char key[25], expected[29], combined[61], bucket[261];
    char proof[128+1+64+1+128+1];
    char *request = NULL, *headers = NULL, *line, *next;
    stqr_u8 random[16], digest[20];
    size_t n = 0, capacity;
    int err, accept = 0, protocol = 0, upgrade = 0, connection = 0, bucket_header=0;
    if ((err = challenge_proof(c, proof, sizeof(proof)))) return err;
    if ((err = sq_random(random, 16))) return err;
    base64(random, 16, key);
    snprintf(combined, sizeof(combined), "%s258EAFA5-E914-47DA-95CA-C5AB0DC85B11", key);
    if ((err = sq_hash(160, combined, strlen(combined), digest))) return err;
    base64(digest, 20, expected);
 if(zero(c->bucket.bytes,16)) memcpy(bucket,c->bucket_selector,strlen(c->bucket_selector)+1); else hex(c->bucket.bytes, 16, bucket);
    capacity = sizeof(proof) + 2048;
    request = sq_alloc(capacity); headers = sq_alloc(16385);
    if (!request || !headers) { err = -ENOMEM; goto out; }
    n = (size_t)snprintf(request, capacity,
        "GET /api/ws HTTP/1.1\r\nHost: %s\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: %s\r\nSec-WebSocket-Protocol: stqr.v2\r\nAuthorization: STQR %s\r\nX-STQR-Bucket: %s\r\nX-STQR-Format: %s\r\n\r\n",
        c->authority, key, proof, bucket, c->format);
    memset(proof, 0, sizeof(proof));
    if (n >= capacity) { err = -E2BIG; goto out; }
    if ((err = sq_send(c->socket, request, n))) {
        if(err==SQ_SEND_NOT_SUBMITTED)err=-EINTR;
        goto out;
    }
    for (n = 0; n < 16384; n++) {
        if ((err = sq_recv(c->socket, headers+n, 1))) goto out;
        if (n >= 3 && !memcmp(headers+n-3, "\r\n\r\n", 4)) { n++; break; }
    }
    if (n == 16384) { err = -E2BIG; goto out; }
    headers[n] = 0;
    if (strncmp(headers, "HTTP/1.1 ", 9) || strlen(headers) < 12 || headers[9] < '1' || headers[9] > '5' || headers[10] < '0' || headers[10] > '9' || headers[11] < '0' || headers[11] > '9') { err = -EPROTO; goto out; }
    c->status = (headers[9]-'0')*100+(headers[10]-'0')*10+headers[11]-'0';
    if (c->status != 101) { err = status_errno(c->status); goto out; }
    line = strstr(headers, "\r\n")+2;
    while ((next = strstr(line, "\r\n")) && next != line) {
        char *value, *tail;
        *next = 0; next += 2;
        value = strchr(line, ':');
        if (!value) { err = -EPROTO; goto out; }
        *value++ = 0; while (*value == ' ' || *value == '\t') value++;
        tail = value+strlen(value); while (tail > value && (tail[-1] == ' ' || tail[-1] == '\t')) *--tail = 0;
        if(samecase(line,"X-STQR-Bucket")) {
            stqr_id resolved;
            if(bucket_header++ || unhex(value,&resolved,16) || zero(resolved.bytes,16) || (!zero(c->bucket.bytes,16) && memcmp(c->bucket.bytes,resolved.bytes,16))) {err=-EPROTO;goto out;}
            c->bucket=resolved;
        }
        if (samecase(line, "Sec-WebSocket-Accept")) { if (accept || strcmp(value, expected)) { err = -EPROTO; goto out; } accept = 1; }
        if (samecase(line, "Sec-WebSocket-Protocol")) { if (protocol || strcmp(value, "stqr.v2")) { err = -EPROTO; goto out; } protocol = 1; }
        if (samecase(line, "Upgrade")) upgrade = samecase(value, "websocket");
        if (samecase(line, "Connection")) connection = contains_token(value, "upgrade");
        if (samecase(line, "Sec-WebSocket-Extensions")) { err = -EPROTO; goto out; }
        line = next;
    }
    err = accept && protocol && upgrade && connection && !zero(c->bucket.bytes,16) ? 0 : -EPROTO;
    if (!err) {
        /* Every handshake has a fresh lifetime, including endpoint-slot reuse.
         * Nonce + monotonic per-client counter avoids socket-address ABA. A
         * saturated counter disables optimistic scope, never aliases a past one. */
        if (zero(c->scope_client.bytes,16)) memcpy(c->scope_client.bytes,random,16);
        c->scope_session=c->scope_sequence==~(stqr_u64)0?0:++c->scope_sequence;
    }
out:
    sq_secret_free(request, capacity); sq_free(headers); return err;
}
static int frame_send_tracked(stqr_client *c, unsigned opcode, const void *data, size_t n, int *submitted) {
    stqr_u8 header[14], mask[4], *masked;
    const stqr_u8 *p = data;
    size_t h = 2, i; int err;
    *submitted=0;
    if (n > SQ_WIRE) return -E2BIG;
    if (!c->socket) return -ENOTCONN;
    if ((err = sq_random(mask, 4))) return err;
    header[0] = 128 | opcode;
    if (n < 126) header[1] = 128 | n;
    else if (n <= 65535) { header[1] = 128|126; header[2] = (n>>8)&255; header[3] = n&255; h = 4; }
    else { header[1] = 128|127; for (i = 0; i < 8; i++) header[2+i] = (stqr_u64)n >> (56-i*8); h = 10; }
    memcpy(header+h, mask, 4); h += 4;
    /* Submit the whole frame in one send. Sending a tiny header first can
     * leave its small payload behind Nagle/delayed ACK on TCP connections. */
    /* sq_send consumes the complete frame before returning. Only the active
     * session keeps scratch space. Each ticket owns its unmasked body. */
    if (c->scope_session && h+n<=8192) {
        if (c->send_capacity<h+n) {
            masked=sq_alloc(h+n);
            if (!masked) return -ENOMEM;
            drop_send_buffer(c);
            c->send_buffer=masked;
            c->send_capacity=h+n;
        }
        masked=c->send_buffer;
    } else {
        masked=sq_alloc(h+n);
        if (!masked) return -ENOMEM;
    }
    memcpy(masked, header, h);
    for (i = 0; i < n; i++) masked[h+i] = p[i] ^ mask[i%4];
    *submitted=1;
    err = sq_send(c->socket, masked, h+n);
    if(err==SQ_SEND_NOT_SUBMITTED) {*submitted=0;err=-EINTR;}
    if (masked!=c->send_buffer) sq_free(masked);
    return err;
}
static int frame_send(stqr_client *c, unsigned opcode, const void *data, size_t n) {
    int submitted;
    return frame_send_tracked(c,opcode,data,n,&submitted);
}
static int message_send_tracked(stqr_client *c, unsigned kind, unsigned op, stqr_id id, struct buf *body, int *submitted) {
    struct buf m = {0}; int err;
    *submitted=0;
    if (body->err) return body->err;
    number(&m, 1, 1); number(&m, kind, 1); number(&m, op, 2); put(&m, id.bytes, 16); put(&m, body->p, body->n);
    err = m.err ? m.err : frame_send_tracked(c, 2, m.p, m.n,submitted); drop(&m); return err;
}
static int message_send(stqr_client *c, unsigned kind, unsigned op, stqr_id id, struct buf *body) {
    int submitted;
    return message_send_tracked(c,kind,op,id,body,&submitted);
}
/* Returns one complete message (0), consumed partial/control progress (1),
 * idle partial state (2), or an error. Polling never waits for missing bytes.
 * Sync callers continue the SAME parser after a partial poll, with the normal
 * inactivity timeout. Actual positive bytes, not readiness, refresh its clock.
 */
static int frame_recv(stqr_client *c, struct buf *m, int polling) {
    struct sq_receive *r=receive_state(c); int progress=0,err;
    for (;;) {
        void *target;size_t wanted;
        if(!r->need)r->need=2;
        if(!r->body) {target=r->header+r->have;wanted=r->need-r->have;}
        else if(r->opcode>=8) {target=r->control+r->control_have;wanted=r->remaining;}
        else {wanted=r->remaining;target=wanted?r->message.p+r->message.n:NULL;}
        if(wanted) {
            err=sq_recv_some(c->socket,target,wanted);
            if(err==-EAGAIN || err==-EWOULDBLOCK) {
                stqr_u64 elapsed=r->started?sq_now_ms()-r->progressed:0;
                if(r->started && c->timeout && elapsed>=c->timeout)return -ETIMEDOUT;
                if(polling)return progress?1:2;
                unsigned wait=c->timeout?(unsigned)(c->timeout-elapsed):0;
                err=sq_wait(c->socket,wait);
                if(err<0)return err;
                if(!err)return -ETIMEDOUT;
                continue;
            }
            if(err<=0)return err?err:-ECONNRESET;
            if((size_t)err>wanted)return -EPROTO;
            progress=1;r->started=1;r->progressed=sq_now_ms();
            async_arm_deadline(c);
            if(!r->body)r->have+=(size_t)err;
            else {r->remaining-=(size_t)err;if(r->opcode>=8)r->control_have+=(size_t)err;else r->message.n+=(size_t)err;}
        }
        if(!r->body) {
            if(r->have<r->need)continue;
            if(r->need==2) {
                unsigned ext=r->header[1]&127;
                if((r->header[0]&112)||(r->header[1]&128))return -EPROTO;
                r->opcode=r->header[0]&15;r->fin=r->header[0]>>7;
                if(ext>=126){r->need=ext==126?4:10;continue;}
            }
            stqr_u64 n=r->header[1]&127;
            if(n>=126) {
                n=0;for(size_t i=2;i<r->need;i++)n=(n<<8)|r->header[i];
                if((r->need==4&&n<126)||(r->need==10&&n<=65535))return -EPROTO;
            }
            if(r->opcode>=8) {
                if(!r->fin||n>125||++r->controls>64)return -EPROTO;
            }else {
                if((!r->fragmented&&r->opcode!=2)||(r->fragmented&&r->opcode!=0)||n>SQ_WIRE||r->message.n>SQ_WIRE-n)return -EPROTO;
                size_t required=r->message.n+(size_t)n;
                if(required>r->message.cap) {
                    size_t cap=r->message.cap?r->message.cap:128;while(cap<required)cap*=2;
                    stqr_u8 *p=sq_alloc(cap);if(!p)return -ENOMEM;
                    if(r->message.n)memcpy(p,r->message.p,r->message.n);
                    sq_free(r->message.p);r->message.p=p;r->message.cap=cap;
                }
            }
            r->body=1;r->remaining=(size_t)n;
            continue;
        }
        if(r->remaining)continue;
        unsigned opcode=r->opcode,fin=r->fin;
        r->body=0;r->have=0;r->need=2;
        if(opcode>=8) {
            size_t n=r->control_have;r->control_have=0;
            if(opcode==8)return -ECONNRESET;
            if(opcode==9){if((err=frame_send(c,10,r->control,n)))return err;}
            else if(opcode!=10)return -EPROTO;
            if(!r->fragmented){r->started=0;async_arm_deadline(c);if(polling){r->controls=0;return 1;}}
        }else if(fin) {
            *m=r->message;memset(&r->message,0,sizeof(r->message));
            receive_drop(r,c->socket);async_arm_deadline(c);return 0;
        }else {
            r->fragmented=1;if(++r->controls>64)return -EPROTO;
        }
    }
}
static int info_decode(struct buf *d, stqr_info *info) {
    const stqr_u8 *p;
    memset(info, 0, sizeof(*info));
    info->length = readnum(d, 8);
    if (boolean(d)) take(d, 32);
    info->flags = (stqr_u32)readnum(d, 4);
    p = take(d, 16); if (p) memcpy(info->runtime.bytes, p, 16);
    info->layout = (stqr_u16)readnum(d, 2);
    return d->err;
}
static int accept_info(stqr_client *c, const stqr_info *info) {
    /* Cluster runtimes belong to individual ranges, never the whole bucket. */
    if (c->capabilities & 8) return 0;
    if (!zero(c->runtime.bytes, 16) && memcmp(c->runtime.bytes, info->runtime.bytes, 16)) return -ESTALE;
    c->runtime = info->runtime; return 0;
}
static int transfer_digest(stqr_u64 caps, const void *data, size_t n, stqr_u8 out[32]) {
    if (caps & STQR_CAP_RAW_TRANSFER) {
        memset(out, 0, 32);
        return 0;
    }
    return sq_hash(256, data, n, out);
}
/* Resolve the digest on the actual owner socket, including after redirects.
 * The request buffer is owned until completion. Only the digest slot changes. */
static int prepare_transfer(stqr_u64 caps, unsigned op, struct buf *body,
                            const void *stream, size_t size, const stqr_u8 **end_digest) {
    struct buf b = *body;
    size_t ignored, at, n;
    const stqr_u8 *data;
    stqr_u64 length;
    if (op != 0x102 && op != 0x103 && op != 0x104) return 0;
    if (b.n < 80) return -EPROTO;
    b.pos = 80;
    if (op == 0x103) readnum(&b, 8);
    if (boolean(&b)) readnum(&b, 8);
    boolean(&b);
    if (boolean(&b)) { readnum(&b, 8); readblob(&b, &ignored); }
    if (readnum(&b, 1) != !!stream) return -EPROTO;
    length = readnum(&b, 8);
    at = b.pos;
    take(&b, 32);
    data = readblob(&b, &n);
    if (done(&b) || (stream ? (length != size || n) : length != n)) return -EPROTO;
    if (stream) { data = stream; n = size; *end_digest = b.p + at; }
    return transfer_digest(caps, data, n, b.p + at);
}

struct download { stqr_u64 capabilities; struct buf data; stqr_u64 length, part; stqr_u8 digest[32]; int started, ended, digest_trailer; };
static int stream_push(struct download *s, unsigned op, struct buf *d, int digest_trailer) {
    stqr_u64 len, part, off; const stqr_u8 *p; size_t n;
    if (op == 13) {
        stqr_info ignored;
        if (s->started) return -EPROTO;
        s->started = 1; s->length = readnum(d, 8);
        s->digest_trailer = digest_trailer;
        if (!digest_trailer) { p = take(d, 32); if (p) memcpy(s->digest, p, 32); }
        if (boolean(d)) info_decode(d, &ignored);
        if (boolean(d)) { readnum(d, 8); readnum(d, 8); readnum(d, 8); }
        if (s->length > STQR_BUFFER_LIMIT) return -E2BIG;
        return done(d);
    }
    if (!s->started || s->ended) return -EPROTO;
    if (op == 5) {
        part = readnum(d, 8); off = readnum(d, 8); p = readblob(d, &n);
        if (done(d) || part != s->part || off != s->data.n || n > SQ_CHUNK || s->data.n > s->length || n > s->length-s->data.n) return -EPROTO;
        put(&s->data, p, n); s->part++; return s->data.err;
    }
    if (op == 6) {
        stqr_u8 digest[32]; int err;
        len = readnum(d, 8); p = take(d, 32);
        if (done(d) || len != s->length || s->data.n != len || (!s->digest_trailer && memcmp(p, s->digest, 32))) return -EPROTO;
        err = transfer_digest(s->capabilities, s->data.p, s->data.n, digest);
        if (err) return err;
        if (memcmp(digest, p, 32)) return -EBADMSG;
        if (s->digest_trailer) memcpy(s->digest, p, 32);
        s->ended = 1; return 0;
    }
    return -EPROTO;
}
static int decode_mark(struct buf *b, stqr_commit_mark *m) {
    const stqr_u8 *p = take(b, 16);
    memset(m, 0, sizeof(*m)); if (p) memcpy(m->boot.bytes, p, 16);
    m->sequence = readnum(b, 8);
    if (done(b) || zero(m->boot.bytes, 16) || !m->sequence) return -EPROTO;
    return 0;
}
static void note_active(stqr_client *, const stqr_commit_mark *);
static int observe_mark(stqr_client *c, struct buf *b) {
    stqr_commit_mark m; int err = decode_mark(b, &m);
    if (err) return err;
    if (!memcmp(c->synced_mark.boot.bytes, m.boot.bytes, 16) && m.sequence <= c->synced_mark.sequence) return 0;
    if (c->pending_mark.sequence && memcmp(c->pending_mark.boot.bytes, m.boot.bytes, 16)) {
        if(prefix_retain(&c->detached_mark,&c->detached_extra,&c->detached_count,&c->pending_mark))c->durability_lost=1;
        memset(&c->pending_mark,0,sizeof(c->pending_mark));
    }
    if (!c->pending_mark.sequence || m.sequence > c->pending_mark.sequence) c->pending_mark = m;
    return 0;
}
/* Header 49 confirms an exact server-boot/bucket prefix already on storage.
 * A generic accepted mark (48) alone never proves that checkpoint completed. */
static int confirm_mark(stqr_client *c, struct buf *b) {
    stqr_commit_mark m;int err=decode_mark(b,&m);if(err)return err;
    note_active(c,&m);return 0;
}
static int dispatch_update(stqr_client *c, unsigned opcode, struct buf *m) {
    if (opcode == 0x11a) return observe_mark(c, m);
    stqr_update u = {0};
    const stqr_u8 *p, *digest; stqr_u8 hash[32];
    unsigned mode; stqr_u64 total; int err;
    p = take(m, 16); if (p) memcpy(u.subscription.bytes, p, 16);
    struct sq_binding *binding=*binding_slot(c,u.subscription);
    int retiring=binding&&binding->retire_prev;
    if (opcode == 0x113) {
        /* Routing is deliberately not guessed by this non-routing C client. */
        if (m->err || zero(u.subscription.bytes, 16)) return -EPROTO;
        u.change = STQR_UPDATE_RESYNC;
        if (c->update && !retiring) c->update(c->update_arg, &u);
        return 0;
    }
    u.cursor = readnum(m, 8);
    u.part = (stqr_u32)readnum(m, 4);
    u.parts = (stqr_u32)readnum(m, 4); u.change = (unsigned)readnum(m, 1);
    u.offset = readnum(m, 8); u.length = readnum(m, 8);
    mode = (unsigned)readnum(m, 1); total = readnum(m, 8);
    digest = take(m, 32); u.data = readblob(m, &u.size);
    if (done(m) || mode || total != u.size || !u.cursor || !u.parts ||
        u.part >= u.parts || u.change > STQR_UPDATE_INVALIDATED ||
        zero(u.subscription.bytes, 16) || u.size > ~(stqr_u64)0-u.offset) return -EPROTO;
    err = transfer_digest(c->capabilities, u.data, u.size, hash);
    if (err) return err;
    if (memcmp(hash, digest, 32)) return -EBADMSG;
    /* A push may contain only part of a ciphertext frame. Trigger a fresh
     * authenticated read instead of passing ciphertext to the application. */
    if(c->encrypted && u.change!=STQR_UPDATE_INVALIDATED){
        u.change=STQR_UPDATE_RESYNC;u.offset=0;u.length=0;u.data=NULL;u.size=0;
    }
    if (u.change == STQR_UPDATE_INVALIDATED) {
        if (u.size || u.part || u.parts != 1 || !binding || !binding->invalidate) return -EPROTO;
        binding->invalidated = 1;
        if (binding->pending) return 0;
        if (c->update && !retiring) c->update(c->update_arg, &u);
        unlink_binding(c,binding_slot(c,u.subscription));
        return 0;
    }
    if (u.change == STQR_UPDATE_RESYNC && binding && binding->pending && !binding->invalidate) {
        /* Recalled before the snapshot arrived. No local edits are possible. */
        struct buf unsub = {0}; stqr_id rid = {{0}};
        binding->invalidated = 1;
        put(&unsub, u.subscription.bytes, 16);
        err = message_send(c, 0, 0x111, rid, &unsub);
        drop(&unsub);
        return err;
    }
    if (u.change == STQR_UPDATE_RESYNC && binding && binding->invalidate) {
        binding->invalidated = 1;
        if (binding->pending) return 0;
        if (c->update && !retiring) c->update(c->update_arg, &u);
        unlink_binding(c,binding_slot(c,u.subscription));
        return 0;
    }
    if (c->update && !retiring) c->update(c->update_arg, &u);
    if(retiring)return 0; /* The queued UNSUB will retire its credit. */
    {
        struct buf ack = {0}; stqr_id rid = {{0}};
        put(&ack, u.subscription.bytes, 16); number(&ack, u.cursor, 8);
        err = message_send(c, 0, 0x114, rid, &ack); drop(&ack);
    }
    return err;
}
/* The node supplies one authoritative range in a redirect. Validate the
 * bucket/range before selecting its primary address; never guess another node. */
static int redirect_patch(stqr_client *c, const stqr_u8 *raw, size_t size) {
    struct buf d = {.p = (stqr_u8 *)raw, .n = size};
    const stqr_u8 *p, *start; stqr_id owner = {{0}};
    stqr_u64 n, j; unsigned bits; char endpoint[512] = {0};
    if (!c->query_valid) return -EPROTO;
    if (!readnum(&d,8) || !readnum(&d,8)) return -EPROTO;
    c->redirect_revision = readnum(&d,8);
    p = take(&d,16);
    if (!p || memcmp(p,c->bucket.bytes,16)) return -EPROTO;
    take(&d,32); boolean(&d); take(&d,32);
    if (readvar(&d) != 1) return -EPROTO;
    start = take(&d,32); bits = (unsigned)readnum(&d,2);
    readnum(&d,8); c->redirect_epoch = readnum(&d,8); readnum(&d,1);
    p = take(&d,16); if (p) memcpy(c->redirect_runtime.bytes,p,16);
    if (!start || bits>256 || !c->redirect_epoch || !c->redirect_revision) return -EPROTO;
    for (unsigned bit=0;bit<bits;bit++)
        if ((start[bit/8] ^ c->query.bytes[bit/8]) & (128>>(bit%8))) return -EPROTO;
    n = readvar(&d); if (!n || n>256) return -EPROTO;
    for (j=0;j<n && !d.err;j++) {
        const stqr_u8 *node = take(&d,16); take(&d,16);
        unsigned role = (unsigned)readnum(&d,1);
        readnum(&d,1); readnum(&d,2); readnum(&d,4);
        if (role==0 && node) {
            if (!zero(owner.bytes,16)) return -EPROTO;
            memcpy(owner.bytes,node,16);
        }
    }
    if (zero(owner.bytes,16)) return -EPROTO;
    n=readvar(&d); if (n>10000) return -EPROTO;
    for (j=0;j<n && !d.err;j++) {
        const stqr_u8 *node=take(&d,16); stqr_u64 addresses=readvar(&d);
        int selected=node && !memcmp(node,owner.bytes,16);
        if (addresses>64) return -EPROTO;
        for (stqr_u64 a=0;a<addresses && !d.err;a++) {
            size_t length; p=readblob(&d,&length);
            if (!p || !length || length>4096) return -EPROTO;
            if (selected && !endpoint[0]) {
                if (length>=sizeof(endpoint) || memchr(p,0,length)) return -E2BIG;
                memcpy(endpoint,p,length); endpoint[length]=0;
            }
        }
    }
    /* Direct routing patches do not contain policy descriptors. */
    if (readvar(&d)!=0 || done(&d) || !endpoint[0]) return -EPROTO;
    /* parse_url validates schemes/authority when the redirect is followed. */
    memcpy(c->redirect,endpoint,sizeof(endpoint));
    {
        struct sq_route **at=&c->routes;
        unsigned bit;
        for(bit=0;bit<=bits;bit++) {
            if(!*at) {*at=sq_alloc(sizeof(**at));if(!*at)return -ENOMEM;}
            if(bit==bits)break;
            at=&(*at)->child[(start[bit/8]>>(7-bit%8))&1];
        }
        memcpy((*at)->endpoint,endpoint,sizeof(endpoint));
        (*at)->revision=c->redirect_revision;(*at)->epoch=c->redirect_epoch;
        (*at)->runtime=c->redirect_runtime;
    }
    return 0;
}
static int async_dispatch(stqr_client *, unsigned, unsigned, const stqr_u8 *, struct buf *);
static void async_fail(stqr_client *, struct sq_channel *, int);
/* An opaque process identity is not an accepted/durable mark. It is usable
 * for reconciliation only after HELLO also negotiated the capability and
 * bound NodeID/ClusterID. Missing metadata is cleared on every reconnect. */
static int observe_process_identity(stqr_client *c,const stqr_u8 *raw,size_t n) {
    struct buf b={.p=(stqr_u8 *)raw,.n=n};const stqr_u8 *process,*epoch;
    process=take(&b,16);epoch=take(&b,16);int resumed=boolean(&b);
    if(done(&b)||!process||!epoch||zero(process,16)||zero(epoch,16))return -EPROTO;
    memcpy(c->process_boot.bytes,process,16);memcpy(c->write_epoch.bytes,epoch,16);c->write_epoch_resumed=resumed;return 0;
}
static int reply_active(stqr_client *c, unsigned op, stqr_id id, struct buf *result, struct download *stream) {
    unsigned skipped = 0;
    struct sq_channel *owner=c->active;
    for (;;) {
        struct buf m = {0}, headers = {0};
        const stqr_u8 *p; size_t n; unsigned kind, opcode;
        /* Dispatching an unrelated asynchronous completion may redirect it to
         * another owner. Our response still belongs to the socket on which
         * this synchronous request was sent. Never wait for it on that other
         * owner's socket while holding the caller's shared framing mutex. */
        if (owner && c->active!=owner) { save_channel(c);load_channel(c,owner); }
        int err = frame_recv(c, &m, 0);
        if (err) { drop(&m); return err; }
        if (readnum(&m, 1) != 1) m.err = -EPROTO;
        kind = (unsigned)readnum(&m, 1); opcode = (unsigned)readnum(&m, 2); p = take(&m, 16);
        if (m.err) { drop(&m); return -EPROTO; }
        if (kind == 3) {
            if (opcode == 0x112 || opcode == 0x113 || opcode == 0x11a) {
                err = dispatch_update(c, opcode, &m); drop(&m);
                if (err) return err;
                continue;
            }
            if (opcode == 5 || opcode == 6 || opcode == 13) {
                p = take(&m, 16);
                if (!p) { drop(&m); return -EPROTO; }
                if (memcmp(p, id.bytes, 16) || !stream) {
                    m.pos -= 16;
                    err = async_dispatch(c, kind, opcode, NULL, &m);
                    drop(&m); if (err < 0) return err;
                    if (!err) return -EPROTO;
                    continue;
                }
                stream->capabilities = c->capabilities;
                err = stream_push(stream, opcode, &m, !!(c->capabilities & STQR_CAP_DIGEST_TRAILER));
                drop(&m); if (err) return err;
                continue;
            }
            drop(&m); if (++skipped > 32) return -EPROTO;
            continue;
        }
        if (kind != 2) { drop(&m); return -EPROTO; }
        if (opcode != op || memcmp(p, id.bytes, 16)) {
            err = async_dispatch(c, kind, opcode, p, &m);
            drop(&m); if (err < 0) return err;
            if (!err) return -EPROTO;
            continue;
        }
        c->status = (int)readvar(&m);
        p = readblob(&m, &n); headers.p = (stqr_u8 *)p; headers.n = n;
        { stqr_u64 count = readvar(&headers), tags[64]; unsigned i, j;
          if (count > 64) headers.err = -EPROTO;
          for (i = 0; i < count && !headers.err; i++) {
              tags[i] = readvar(&headers);
              for (j = 0; j < i; j++) if (tags[j] == tags[i]) headers.err = -EPROTO;
              { const stqr_u8 *value = readblob(&headers, &n);
                if (tags[i] == 2 && (c->status == 301 || c->status == 302) && !headers.err) {
                    int decoded = redirect_patch(c,value,n);
                    if (decoded) headers.err = decoded;
                }
                if (tags[i] == 51 && op == 1 && !headers.err) {
                    if (n!=32 || zero(value,16)) headers.err=-EPROTO;
                    else {memcpy(c->socket_id.bytes,value,16);memcpy(c->drained.bytes,value+16,16);}
                }
                if (tags[i] == 50 && op == 1 && !headers.err) headers.err=observe_process_identity(c,value,n);
                if ((tags[i] == 48 || tags[i] == 49) && !headers.err) {
                    struct buf mark = {.p = (stqr_u8 *)value, .n = n};
                    int observed = tags[i]==48?observe_mark(c, &mark):confirm_mark(c, &mark);
                    if (observed) headers.err = observed;
                }
              }
          }
        }
        if (m.err || done(&headers) || c->status < 100 || c->status > 599) { drop(&m); return -EPROTO; }
        if (c->status >= 300) { err = status_errno(c->status); drop(&m); return err; }
        put(result, m.p+m.pos, m.n-m.pos); drop(&m); return result->err;
    }
}
static int reply(stqr_client *c, unsigned op, stqr_id id, struct buf *result, struct download *stream) {
    struct sq_channel *owner=c->active;
    int err;
    /* Synchronous requests are not in the async registry. Protect their
     * owner from LRU reuse during nested asynchronous redirects, including
     * error returns. Dial/handshake may precede channel creation; no async
     * request can already be pending in that case. */
    if (owner) owner->reply_waiters++;
    err=reply_active(c,op,id,result,stream);
    if (owner) {
        if (c->active!=owner) { save_channel(c);load_channel(c,owner); }
        owner->reply_waiters--;
    }
    return err;
}
static void broken_error(stqr_client *c,int error) {
    if(c->active)stqr_current_owner(c,&c->failed_owner);
    int notify=c->socket!=NULL;
    c->breaking++;
    async_fail(c,c->active,error);
    drop_send_buffer(c);
    receive_drop(receive_state(c),c->socket);
    sq_disconnect(c->socket); c->socket = NULL;
    forget_bindings(c,c->active);save_channel(c);
    c->breaking--;
    if (notify && c->update) c->update(c->update_arg, NULL);
}
static void broken(stqr_client *c) {broken_error(c,-ECONNRESET);}
static int send_payload(stqr_client *c, stqr_id id, const void *data, size_t n, const stqr_u8 hash[32]) {
    size_t pos = 0; stqr_u64 part = 0; int err = 0;
    while (!err && pos < n) {
        struct buf chunk = {0}; stqr_id rid; size_t count = n-pos < SQ_CHUNK ? n-pos : SQ_CHUNK;
        err = stqr_request_id(&rid);
        if (err) return err;
        put(&chunk, id.bytes, 16); number(&chunk, part++, 8); number(&chunk, pos, 8);
        blob(&chunk, (const stqr_u8 *)data+pos, count);
        err = message_send(c, 0, 5, rid, &chunk);
        drop(&chunk); pos += count;
    }
    if (!err) {
        struct buf end = {0}; stqr_id rid;
        err = stqr_request_id(&rid);
        if (err) return err;
        put(&end, id.bytes, 16); number(&end, n, 8); put(&end, hash, 32);
        err = message_send(c, 0, 6, rid, &end);
        drop(&end);
    }
    return err;
}
/* Canonical retry bodies retain legacy framing. Re-encode only their tiny
 * streamed tuple after selecting the actual owner, since redirects may change
 * the negotiated capabilities. Request IDs and replay semantics are unchanged. */
static int trailer_upload_header(struct buf *out,const struct buf *legacy,size_t size) {
    if (legacy->n < 42) return -EPROTO;
    struct buf tuple=*legacy;tuple.pos=legacy->n-42;
    if (readnum(&tuple,1)!=1 || readnum(&tuple,8)!=size) return -EPROTO;
    take(&tuple,32);size_t n;readblob(&tuple,&n);
    if (done(&tuple) || n) return -EPROTO;
    put(out,legacy->p,legacy->n-42);number(out,2,1);number(out,size,8);blob(out,NULL,0);
    return out->err;
}
static int request_payload(stqr_client *c, unsigned op, struct buf *body, stqr_id id, int mutation, struct buf *result, struct download *s, const void *payload, size_t size, const stqr_u8 *hash) {
    int err;
    stqr_u64 prior_caps = c ? c->capabilities : 0;
    stqr_u64 started = sq_now_ms();
    if(encrypted_object_wire_forbidden(c,op))return -EOPNOTSUPP;
    if(c && c->retiring){int failed=0;err=drain_retirements(c,&failed);if(err&&(failed||op==0x110||op==0x123||op==0x124||op==0x125))return err;}
    if (!c) return -EINVAL;
    if (!c->socket && op != 1) return -ENOTCONN;
    if (!c->socket) return -ENOTCONN;
    if (mutation>1)c->accepted_visibility=1;
    if (mutation && any_lost(c) && !accepted_visibility_after_loss(c,op,mutation)) return -ESTALE;
    if (body->err) return body->err;
    if (zero(id.bytes,16)) { if (mutation) return -EINVAL; if ((err=stqr_request_id(&id))) return err; }
    for (unsigned redirects=0;redirects<16;) {
        struct buf wrapped={0},trailer_body={0}; unsigned wire_op=op; struct buf *wire_body=body; int submitted=0;
        /* Redirect/reconnect can change the peer's accepted capabilities. */
        if(mutation && any_lost(c) && !accepted_visibility_after_loss(c,op,mutation))return -ESTALE;
        if (mutation>1 && !(c->capabilities&STQR_CAP_DURABILITY)) return -EOPNOTSUPP;
        if (payload && mutation>1 && !(c->capabilities&STQR_CAP_ACCEPTED_STREAMS)) return -EOPNOTSUPP;
        if ((prior_caps ^ c->capabilities) & STQR_CAP_RAW_TRANSFER) {
            err = prepare_transfer(c->capabilities, op, body, payload, size, &hash);
            if (err) return err;
            prior_caps = c->capabilities;
        }
        if (payload && (c->capabilities & STQR_CAP_DIGEST_TRAILER)) {
            err=trailer_upload_header(&trailer_body,body,size);
            if (err) {drop(&trailer_body);return err;}
            wire_body=&trailer_body;
        }
        c->status=0; c->redirect[0]=0;
        c->query_valid=((op>=0x100 && op<=0x110) || op==0x123||op==0x124) && body->n>=80;
        if (c->query_valid) memcpy(c->query.bytes,body->p+16,32);
        if (mutation>1 && (c->capabilities & STQR_CAP_DURABILITY)) {
            if (body->n<80) {drop(&trailer_body);return -EINVAL;}
            put(&wrapped,wire_body->p,80); number(&wrapped,op,2); put(&wrapped,wire_body->p+80,wire_body->n-80);
            wire_op=0x118; wire_body=&wrapped;
        }
        if(c->active)c->active->submitted=++c->async_sequence;
        err=message_send_tracked(c,1,wire_op,id,wire_body,&submitted);
        if (!err && payload) err=send_payload(c,id,payload,size,hash);
        if (!err) err=reply(c,wire_op,id,result,s);
        drop(&wrapped); drop(&trailer_body);
        /* Definite local rejection leaves this socket and unrelated requests
         * intact. Once the first frame was submitted, every later error can
         * have an unknown outcome (including streaming payload failures). */
        if(err && !submitted)return err;
        /* 503 denotes temporary cluster backpressure, including quota-credit
         * transfer and maintenance. It is not a permanent filesystem failure.
         * Retry the identical operation/ID on this connection; never reissue an
         * uncertain transport failure here. Bound retries by the caller's timeout.
         */
        if (err && c->status==503) {
            stqr_u64 elapsed = sq_now_ms()-started;
            if (elapsed >= c->timeout) return err;
            err = sq_pause((unsigned)((c->timeout-elapsed)<50 ? c->timeout-elapsed : 50));
            if (err) return err;
            drop(result);
            if (s) { drop(&s->data); memset(s,0,sizeof(*s)); }
            continue;
        }
        if (err && (c->status==301 || c->status==302) && c->redirect[0]) {
            redirects++;
            char endpoint[512]; stqr_u64 revision=c->redirect_revision, epoch=c->redirect_epoch;
            stqr_id runtime=c->redirect_runtime;
            memcpy(endpoint,c->redirect,sizeof(endpoint));
            /* Retain every owner's touches for the caller's explicit fence.
             * Following a placement redirect must never initiate a sync. */
            err=select_endpoint(c,endpoint); if (err) return err;
            for (unsigned k=0;k<8;k++) { body->p[48+k]=(stqr_u8)(revision>>(k*8)); body->p[56+k]=(stqr_u8)(epoch>>(k*8)); }
            memcpy(body->p+64,runtime.bytes,16);
            drop(result);
            if (s) { drop(&s->data); memset(s,0,sizeof(*s)); }
            continue;
        }
        if (err && !c->status) {
            if (mutation) c->durability_lost=1;
            broken_error(c,err);
            /* Reads may be retried under the original ID. A submitted write
             * remains uncertain; reconnect must never erase its fence error. */
            if (!mutation && op != 1 && err!=-EPROTO && err!=-EBADMSG && sq_now_ms()-started < c->timeout) {
                err = sq_pause(50);
                if (!err) err = reconnect_active(c);
                if (!err) {
                    drop(result);
                    if (s) { drop(&s->data); memset(s,0,sizeof(*s)); }
                    continue;
                }
            }
            return mutation ? -EINPROGRESS : err;
        }
        if (err==-EPROTO || err==-EBADMSG) { if (mutation) c->durability_lost=1; broken_error(c,err); }
        return err;
    }
    return -ELOOP;
}
static int request(stqr_client *c, unsigned op, struct buf *body, stqr_id id, int mutation, struct buf *result, struct download *s) {
    return request_payload(c,op,body,id,mutation,result,s,NULL,0,NULL);
}
static int connect_active_once(stqr_client *c) {
    struct buf body = {0}, result = {0}; stqr_id id = {{0}}; int err;
    if (!c) return -EINVAL;
    stqr_id previous_node=c->node, previous_cluster=c->cluster, prior=c->socket_id;
    stqr_u64 previous_capabilities=c->capabilities;
    broken(c); c->status = 0;
    err = sq_connect(&c->socket, c->host, c->port, c->timeout);
    if (!err) err = handshake(c);
    if (err) { broken(c); return err; }
    c->status = 0;
    memset(&c->process_boot,0,sizeof(c->process_boot));memset(&c->write_epoch,0,sizeof(c->write_epoch));c->write_epoch_resumed=0;
    number(&body, 2, 2); number(&body, 2, 2); number(&body, STQR_CAP_DURABILITY|STQR_CAP_CONNECTION_SYNC|STQR_CAP_ACCEPTED_STREAMS|STQR_CAP_ORDERED_MUTATION_PUSH|STQR_CAP_RESTART_RECONCILIATION|STQR_CAP_SOCKET_DRAIN|STQR_CAP_DIGEST_TRAILER|STQR_CAP_RAW_TRANSFER, 8); blob(&body, "stqr-c", 6);
    if ((previous_capabilities&STQR_CAP_SOCKET_DRAIN) && !zero(prior.bytes,16))
        put(&body,prior.bytes,16);
    memset(&c->socket_id,0,sizeof(c->socket_id));memset(&c->drained,0,sizeof(c->drained));
    err = request(c, 1, &body, id, 0, &result, NULL);
    if (!err) {
        if (readnum(&result, 2) != 2) result.err = -EPROTO;
        c->capabilities = readnum(&result, 8);
        const stqr_u8 *node=take(&result,16),*cluster=take(&result,16);take(&result,16);
        if(node)memcpy(c->node.bytes,node,16);
        if(cluster)memcpy(c->cluster.bytes,cluster,16);
        err=done(&result);
        if(!err && ((!zero(previous_node.bytes,16) && memcmp(previous_node.bytes,c->node.bytes,16)) || (!zero(previous_cluster.bytes,16) && memcmp(previous_cluster.bytes,c->cluster.bytes,16))))err=-ESTALE;
        if(!err&&(c->capabilities&STQR_CAP_RESTART_RECONCILIATION)&&(zero(c->process_boot.bytes,16)||zero(c->write_epoch.bytes,16)))err=-EPROTO;
        if(!(c->capabilities&STQR_CAP_RESTART_RECONCILIATION)){memset(&c->process_boot,0,sizeof(c->process_boot));memset(&c->write_epoch,0,sizeof(c->write_epoch));c->write_epoch_resumed=0;}
    }
    drop(&body); drop(&result);
    if (err) {
        /* An unverified HELLO must not replace the identity expected by the
         * next attempt or enable restart proofs from this failed handshake. */
        c->socket_id=prior;memset(&c->drained,0,sizeof(c->drained));
        c->node=previous_node;c->cluster=previous_cluster;c->capabilities=previous_capabilities;
        memset(&c->process_boot,0,sizeof(c->process_boot));memset(&c->write_epoch,0,sizeof(c->write_epoch));c->write_epoch_resumed=0;
        broken(c);
    }
    else { if(c->active)c->active->receive_error=0;save_channel(c); if (c->readable) {
        sq_set_readable(c->socket,c->readable,c->readable_arg);
        c->readable(c->readable_arg); /* Notification only, like a socket edge. */
    } }
    return err;
}
/* Retry only transient transport failures. Permission, protocol and ownership
 * failures are final. Keep this policy in the SDK, including nonblocking-owner
 * reconnect workers; consumers need not reopen the bucket or lose its history. */
static int reconnect_active(stqr_client *c) {
    if(!c)return -EINVAL;
    unsigned budget=c->timeout, backoff=50;
    if(!budget)return connect_active_once(c);
    stqr_u64 started=sq_now_ms();
    int err;
    for(;;){
        stqr_u64 elapsed=sq_now_ms()-started;
        if(elapsed>=budget)return -ETIMEDOUT;
        c->timeout=budget-(unsigned)elapsed;
        err=connect_active_once(c);
        c->timeout=budget;
        if(!err)return 0;
        if(c->status && c->status!=503)return err;
        if(err!=-ECONNRESET && err!=-ECONNREFUSED && err!=-ETIMEDOUT && err!=-EPIPE && err!=-ENOTCONN && err!=-EHOSTUNREACH && err!=-ENETUNREACH && c->status!=503)return err;
        elapsed=sq_now_ms()-started;
        if(elapsed>=budget)return err;
        unsigned wait=backoff;
        if(wait>budget-elapsed)wait=(unsigned)(budget-elapsed);
        if((err=sq_pause(wait)))return err;
        if(backoff<1000)backoff*=2;
    }
}
int stqr_reconnect(stqr_client *c) {
    if (!c) return -EINVAL;
    disconnect_channels(c);
    return reconnect_active(c);
}
static int dial_bucket(stqr_client **out, const char *url, const char *user, const char *password, stqr_id bucket, const char *selector, const char *format, unsigned timeout) {
    stqr_client *c; size_t u, p, n; int err;
    if (!out) return -EINVAL;
    *out = NULL;
    if (!user || !password || !*user || !*password || strchr(user, ':') || (zero(bucket.bytes, 16) && !selector) || !timeout || timeout > 3600000) return -EINVAL;
    if (!format || !*format || strlen(format) > 255 || format[0] == ' ' || format[strlen(format)-1] == ' ') return -EINVAL;
    for (n = 0; format[n]; n++) if ((unsigned char)format[n] < 32 || (unsigned char)format[n] == 127) return -EINVAL;
    u = strlen(user); p = strlen(password);
    if (u > 128 || p > 4096) return -E2BIG;
    c = sq_alloc(sizeof(*c)); if (!c) return -ENOMEM;
    c->bucket = bucket; c->timeout = timeout;
 if(selector) memcpy(c->bucket_selector,selector,strlen(selector)+1);
    memcpy(c->format, format, strlen(format)+1);
    if ((err = parse_url(c, url))) { sq_free(c); return err; }
    n = u+p+1;
    c->authorization_len = n+1; c->authorization = sq_alloc(c->authorization_len);
    if (!c->authorization) { stqr_close(c); return -ENOMEM; }
    memcpy(c->authorization, user, u); c->authorization[u] = ':';
    memcpy(c->authorization+u+1, password, p);
    err = stqr_reconnect(c);
    if (err) { stqr_close(c); return err; }
    if(c->capabilities&STQR_CAP_ENCRYPTED_BUCKETS){
        struct buf body={0},reply={0};stqr_id rid={{0}};
        char canonical[33], credential[192], packed[256];
        const stqr_u8 *actual;size_t length;unsigned state, encrypted;
        hex(c->bucket.bytes,16,canonical);blob(&body,canonical,32);
        err=request(c,0x10c,&body,rid,0,&reply,NULL);
        if(!err){
            actual=take(&reply,16);
            if(!actual||memcmp(actual,c->bucket.bytes,16))reply.err=-EPROTO;
            readnum(&reply,8);readblob(&reply,&length);
            state=(unsigned)readnum(&reply,1);
            for(unsigned i=0;i<3;i++)readnum(&reply,1);
            for(unsigned i=0;i<3;i++)readnum(&reply,2);
            boolean(&reply);readnum(&reply,2);readnum(&reply,8);
            readnum(&reply,1);readnum(&reply,8);boolean(&reply);
            readnum(&reply,8);readnum(&reply,4);readnum(&reply,4);
            encrypted=(unsigned)boolean(&reply);
            actual=readblob(&reply,&length);
            if(!actual||length>=sizeof(packed))reply.err=-EPROTO;
            else {if(length)memcpy(packed,actual,length);packed[length]=0;}
            actual=readblob(&reply,&length);
            if(!actual||length>=sizeof(credential))reply.err=-EPROTO;
            else {if(length)memcpy(credential,actual,length);credential[length]=0;}
            if(done(&reply)||state>2||encrypted>1)err=-EPROTO;
            else if(encrypted){
                c->encrypted=1;
                stqr_u8 *keys = sq_alloc(64);
                if (!keys) err = -ENOMEM;
                else {
                    err = sq_open_bucket_key(password, credential, packed, keys);
                    if (!err) err = sq_id_key(keys, keys + 32);
                    if (!err) err = sq_bucket_crypto_init(&c->crypto, keys, keys + 32);
                    sq_secret_free(keys, 64);
                }
                if(!err)c->encryption_ready=1;
            } else if(packed[0])err=-EPROTO;
        }
        drop(&body);drop(&reply);
        if(err){stqr_close(c);return err;}
    }
    *out = c; return 0;
}
int stqr_dial(stqr_client **out,const char *url,const char *user,const char *password,stqr_id bucket,const char *format,unsigned timeout) {
 return dial_bucket(out,url,user,password,bucket,NULL,format,timeout);
}
int stqr_dial_bucket(stqr_client **out,const char *url,const char *user,const char *password,const char *selector,const char *format,unsigned timeout) {
 stqr_id id={{0}};
 if(!out)return -EINVAL;
 *out=NULL;
 if(!selector || !*selector || strlen(selector)>260)return -EINVAL;
 /* HTTP trims optional edge whitespace; reject it instead of selecting the
  * distinct trimmed name. Internal spaces and name: literals stay intact. */
 if(selector[0]==' ' || selector[strlen(selector)-1]==' ')return -EINVAL;
 for(size_t i=0;selector[i];i++)if((unsigned char)selector[i]<32 || (unsigned char)selector[i]==127)return -EINVAL;
 if(!unhex(selector,&id,16)) {
  if(zero(id.bytes,16))return -EINVAL;
  return dial_bucket(out,url,user,password,id,NULL,format,timeout);
 }
 memset(&id,0,sizeof(id));
 return dial_bucket(out,url,user,password,id,selector,format,timeout);
}
int stqr_bucket_id(const stqr_client *c,stqr_id *out) {
 if(!c || !out)return -EINVAL;
 *out=c->bucket;return 0;
}

void stqr_close(stqr_client *c) {
    if (!c) return;
    c->closing=1;async_sync_cancel_all(c,-ECONNRESET);
    disconnect_channels(c);
    unknown_drop_all(c);
    while(c->append_attempts){struct sq_append_attempt *next=c->append_attempts->next;
        sq_free(c->append_attempts);c->append_attempts=next;}
    if(!c->channels)prefix_drop(c->detached_extra);
    while (c->channels) { struct sq_channel *next=c->channels->next; prefix_drop(c->channels->detached_extra); sq_free(c->channels); c->channels=next; }
    route_free(c->routes);
    if (c->encryption_ready) sq_bucket_crypto_free(&c->crypto);
    sq_secret_free(c->authorization, c->authorization_len); sq_secret_free(c, sizeof(*c));
}
static int sq_append_attempt_present(stqr_client *c,stqr_id request_id){
    for(struct sq_append_attempt *a=c->append_attempts;a;a=a->next)
        if(!memcmp(a->request_id.bytes,request_id.bytes,16))return 1;
    return 0;
}
static int sq_append_attempt_record(stqr_client *c,stqr_id request_id){
    if(zero(request_id.bytes,16))return -EINVAL;
    if(sq_append_attempt_present(c,request_id))return -ESTALE;
    struct sq_append_attempt *a=sq_alloc(sizeof(*a));if(!a)return -ENOMEM;
    a->request_id=request_id;a->next=c->append_attempts;c->append_attempts=a;
    return 0;
}
static void sq_append_attempt_forget(stqr_client *c,stqr_id request_id){
    struct sq_append_attempt **at=&c->append_attempts;
    while(*at){struct sq_append_attempt *a=*at;
        if(!memcmp(a->request_id.bytes,request_id.bytes,16)){
            *at=a->next;sq_free(a);return;
        }
        at=&a->next;
    }
}
static void reference_mode(stqr_client *c, struct buf *b, stqr_object_id id,int connect) {
    struct sq_route *r=c->routes,*best=NULL;unsigned bit;
    if(c->encrypted){
        stqr_object_id wire;
        if(!c->encryption_ready){b->err=-EACCES;return;}
        b->err=sq_crypt_id(&c->crypto,id.bytes,wire.bytes,0);
        if(b->err)return;
        id=wire;
    }
    for(bit=0;r&&bit<=256;bit++) {
        if(r->endpoint[0]&&(!best||r->revision>=best->revision))best=r;
        if(bit==256)break;
        r=r->child[(id.bytes[bit/8]>>(7-bit%8))&1];
    }
    if(best) {int err=select_endpoint_mode(c,best->endpoint,connect&&!c->nonblocking_owners);if(err){b->err=err;return;}}
    if(connect&&c->nonblocking_owners&&!c->socket){stqr_current_owner(c,&c->failed_owner);b->err=-ENOTCONN;return;}
    put(b,c->bucket.bytes,16);put(b,id.bytes,32);
    number(b,best?best->revision:0,8);number(b,best?best->epoch:0,8);
    put(b,best?best->runtime.bytes:c->runtime.bytes,16);
}
static void reference(stqr_client *c,struct buf *b,stqr_object_id id) { reference_mode(c,b,id,1); }
struct stqr_owner_reconnect { stqr_client *dial; stqr_request_owner ticket; int result, waited; };
static struct sq_channel *owner_channel(stqr_client *c,const stqr_request_owner *ticket) {
    if(!c||!ticket||!ticket->owner||memcmp(ticket->client.bytes,c->scope_client.bytes,16))return NULL;
    for(struct sq_channel *s=c->channels;s;s=s->next)if(s->owner_id==ticket->owner)return s;
    return NULL;
}
int stqr_current_owner(stqr_client *c,stqr_request_owner *out) {
    int err;if(!c||!out)return -EINVAL;
    memset(out,0,sizeof(*out));err=ensure_channel(c);if(err)return err;
    if(zero(c->scope_client.bytes,16)){err=sq_random(c->scope_client.bytes,16);if(err)return err;}
    if(!c->active->owner_id){if(c->owner_sequence==~(stqr_u64)0)return -EOVERFLOW;c->active->owner_id=++c->owner_sequence;}
    out->client=c->scope_client;out->owner=c->active->owner_id;return 0;
}
int stqr_prepare_owner(stqr_client *c,stqr_object_id object,stqr_request_owner *out) {
    struct buf b={0};if(!c||!out)return -EINVAL;
    reference_mode(c,&b,object,0);int err=b.err;drop(&b);
    return err?err:stqr_current_owner(c,out);
}
int stqr_completion_owner(const stqr_client *c,stqr_request_owner *out) {
    if(!c||!out)return -EINVAL;
    *out=c->completing_owner;return out->owner?0:-ENOENT;
}
int stqr_failed_owner(const stqr_client *c,stqr_request_owner *out) {
    if(!c||!out)return -EINVAL;
    *out=c->failed_owner;return out->owner?0:-ENOENT;
}
void stqr_owner_reconnect_cancel(stqr_owner_reconnect *p) {
    if(p){stqr_close(p->dial);sq_free(p);}
}
int stqr_owner_reconnect_begin(stqr_client *c,const stqr_request_owner *ticket,stqr_owner_reconnect **out) {
    struct sq_channel *s;stqr_owner_reconnect *p;stqr_client *d;
    if(!out)return -EINVAL;
    *out=NULL;
    if(!(s=owner_channel(c,ticket)))return -ESTALE;
    save_channel(c);
    if(s->socket)return 0;
    if(c->scope_sequence==~(stqr_u64)0)return -EOVERFLOW;
    p=sq_alloc(sizeof(*p));d=sq_alloc(sizeof(*d));
    if(!p||!d){sq_free(p);sq_free(d);return -ENOMEM;}
    p->dial=d;p->ticket=*ticket;
    d->authorization_len=c->authorization_len;d->authorization=sq_alloc(d->authorization_len);
    if(d->authorization_len&&!d->authorization){stqr_owner_reconnect_cancel(p);return -ENOMEM;}
    if(d->authorization_len)memcpy(d->authorization,c->authorization,d->authorization_len);
    memcpy(d->host,s->host,sizeof(d->host));memcpy(d->authority,s->authority,sizeof(d->authority));d->port=s->port;
    memcpy(d->format,c->format,sizeof(d->format));memcpy(d->bucket_selector,c->bucket_selector,sizeof(d->bucket_selector));
    d->bucket=c->bucket;d->timeout=c->timeout;d->accepted_visibility=c->accepted_visibility;
    d->node=s->node;d->cluster=c->cluster;
    if(unknown_channel_pending(c,s))d->socket_id=s->socket_id;
    /* The private dial inherits this owner's negotiated retry policy even
     * before its first replacement HELLO can be received. */
    d->capabilities=s->capabilities;
    d->scope_client=c->scope_client;d->scope_sequence=c->scope_sequence++;
    *out=p;return 0;
}
int stqr_owner_reconnect_wait(stqr_owner_reconnect *p) {
    if(!p||p->waited)return -EINVAL;
    p->waited=1;
    p->result=reconnect_active(p->dial);return p->result;
}
int stqr_owner_reconnect_finish(stqr_client *c,stqr_owner_reconnect *p) {
    struct sq_channel *s,*previous;int err,installed=0;
    if(!p)return 0;
    err=p->waited?p->result:-EINVAL;
    if(!err){
        s=owner_channel(c,&p->ticket);
        if(!s)err=-ESTALE;
        else {
            save_channel(c);
            if(!s->socket){
                stqr_client *d=p->dial;previous=c->active;
                receive_drop(&s->receive,s->socket);
                struct sq_receive *received=receive_state(d);s->receive=*received;memset(received,0,sizeof(*received));
                s->socket=d->socket;d->socket=NULL;save_channel(d);
                s->runtime=d->runtime;s->capabilities=d->capabilities;s->scope_session=d->scope_session;
                s->node=d->node;s->cluster=d->cluster;s->process_boot=d->process_boot;s->write_epoch=d->write_epoch;s->write_epoch_resumed=d->write_epoch_resumed;
                s->socket_id=d->socket_id;s->drained=d->drained;
                s->receive_error=0;installed=1;
                if(c->readable)sq_set_readable(s->socket,c->readable,c->readable_arg);
                if(previous==s)load_channel(c,s);
            }
        }
    }
    if(err)async_sync_reconnect_failure(c,owner_channel(c,&p->ticket),err);
    stqr_owner_reconnect_cancel(p);
    if(!err&&installed&&c->readable)c->readable(c->readable_arg);
    return err;
}
static int options(struct buf *b, const stqr_options *o) {
    if (!o || zero(o->request_id.bytes, 16)) return -EINVAL;
    number(b, !!o->has_length, 1); if (o->has_length) number(b, o->length, 8);
    number(b, !!o->absent, 1);
 number(b, !!o->has_compare, 1);
 if (o->has_compare) {
 if (o->compare_size > SQ_CHUNK || (o->compare_size && !o->compare)) return -EINVAL;
 number(b, o->compare_offset, 8); blob(b, o->compare, o->compare_size);
 }
 return b->err;
}
int stqr_stat(stqr_client *c, stqr_object_id id, stqr_info *info) {
    struct buf body = {0}, r = {0}; stqr_id rid = {{0}}; int err;
    if (!c || !info) return -EINVAL;
    if(c->encrypted){void *data=NULL;size_t length=0;
        err=stqr_get(c,id,&data,&length,info);
        sq_secret_free(data,length);
        return err;
    }
    reference(c, &body, id); err = request(c, 0x107, &body, rid, 0, &r, NULL);
    if (!err) { info_decode(&r, info); err = done(&r); if (!err) err = accept_info(c, info); }
    drop(&body); drop(&r); return err;
}
/* Keep at most one authenticated full response per client. The wire CAS
 * still compares every affected frame, including untouched boundary bytes. */
static void remember_wire(stqr_client *c, stqr_object_id id, void *wire, size_t n) {
    if (!c->scope_session || !wire || n > SQ_CHUNK + SQ_CIPHER_BLOCK) {
        sq_free(wire);
        return;
    }
    sq_free(c->observation.wire);
    c->observation.wire=wire;
    c->observation.length=n;
    c->observation.object=id;
    c->observation.bucket=c->bucket;
    c->observation.session=c->scope_session;
}

static int take_wire(stqr_client *c, stqr_object_id id, unsigned whole, stqr_u64 off,
                     const void *expected, size_t en, void **wire, size_t *wire_n,
                     stqr_u8 **plain, size_t *plain_n) {
    if (!c->observation.wire || !c->socket || !en || c->crypto_retry_depth ||
        c->observation.session!=c->scope_session ||
        memcmp(c->observation.object.bytes,id.bytes,sizeof(id.bytes)) ||
        memcmp(c->observation.bucket.bytes,c->bucket.bytes,sizeof(c->bucket.bytes)))
        return 0;
    void *candidate=c->observation.wire;
    size_t n=c->observation.length, length=0;
    stqr_u8 *clear=NULL;
    c->observation.wire=NULL;
    /* A mismatch here says nothing about the live object. Read it again. */
    if (sq_decrypt_value(&c->crypto,id.bytes,candidate,n,&clear,&length) ||
        (whole && en!=length) || off>length || en>length-off ||
        memcmp(clear+(size_t)off,expected,en)) {
        if (clear) sq_secret_free(clear,length);
        sq_free(candidate);
        return 0;
    }
    *wire=candidate;
    *wire_n=n;
    *plain=clear;
    *plain_n=length;
    return 1;
}

static int get(stqr_client *c, stqr_object_id id, int ranged, stqr_u64 offset, stqr_u64 length, void **data, size_t *actual, stqr_info *info) {
    struct buf body = {0}, r = {0}; struct download s = {0}; stqr_id rid = {{0}};
    const stqr_u8 *digest, *inline_data; size_t n; stqr_u64 total, range_length = 0; unsigned mode; int err;
    if (!data || !actual || !info) return -EINVAL;
    *data = NULL; *actual = 0;
    if (!c || (ranged && length > ~(stqr_u64)0-offset)) return -EINVAL;
    if(c->encrypted&&!c->crypto_internal){
        void *wire=NULL;size_t wire_length=0,plain_length=0;
        stqr_u8 *plain=NULL;
        struct sq_read_window w = sq_plan_range(offset,length);
        c->crypto_internal=1;
        err=get(c,id,ranged,w.start,w.size,&wire,&wire_length,info);
        /* Raw ranges past EOF return 400. The encrypted API clips to EOF. */
        if(ranged && w.start && err == -EINVAL && c->status == 400) {
            w = sq_plan_range(0,0);
            err=get(c,id,1,w.start,w.size,&wire,&wire_length,info);
        }
        c->crypto_internal=0;
        if(err)return err;
        if(ranged) {
            err=sq_open_window(&c->crypto,id.bytes,w,offset,length,wire,wire_length,
                               info,data,actual);
        } else {
            err=sq_decrypt_value(&c->crypto,id.bytes,wire,wire_length,&plain,&plain_length);
            if(!err && wire_length==info->length){remember_wire(c,id,wire,wire_length);wire=NULL;}
            if(!err){info->length=plain_length;*data=plain;*actual=plain_length;}
        }
        sq_free(wire);
        return err;
    }
    reference(c, &body, id);
    if (ranged) { number(&body, offset, 8); number(&body, length, 8); }
    number(&body, 0, 1); /* optional read byte predicate */
    err = request(c, ranged ? 0x101 : 0x100, &body, rid, 0, &r, &s);
    if (err) goto out;
    info_decode(&r, info);
    if (ranged) {
        if (readnum(&r, 8) != offset) r.err = -EPROTO;
        range_length = readnum(&r, 8);
        if (readnum(&r, 8) != info->length || range_length > length || offset > info->length || range_length > info->length-offset) r.err = -EPROTO;
    }
    mode = (unsigned)readnum(&r, 1); total = readnum(&r, 8); digest = mode == 2 ? NULL : take(&r, 32); inline_data = readblob(&r, &n);
    err = done(&r);
    if (err || mode > 2 || (mode == 2 && !(c->capabilities & STQR_CAP_DIGEST_TRAILER)) || total != (ranged ? range_length : info->length)) { err = -EPROTO; goto out; }
    if (total > STQR_BUFFER_LIMIT) { err = -E2BIG; goto out; }
    if (mode == 0) {
        stqr_u8 hash[32];
        if (s.started || n != total) { err = -EPROTO; goto out; }
        err = transfer_digest(c->capabilities, inline_data, n, hash);
        if (err) goto out;
        if (memcmp(hash, digest, 32)) { err = -EBADMSG; goto out; }
        put(&s.data, inline_data, n);
        if (s.data.err) { err = s.data.err; goto out; }
    } else if (n || !s.ended || total != s.length || s.digest_trailer != (mode == 2) || (mode == 1 && memcmp(digest, s.digest, 32))) { err = -EPROTO; goto out; }
    err = accept_info(c, info);
    if (!err) { *data = s.data.p; *actual = s.data.n; s.data.p = NULL; }
out:
    if (err == -EPROTO || err == -EBADMSG || (err == -E2BIG && s.started && !s.ended)) broken_error(c,err);
    drop(&body); drop(&r); drop(&s.data); return err;
}
int stqr_get(stqr_client *c, stqr_object_id id, void **data, size_t *n, stqr_info *info) { return get(c,id,0,0,0,data,n,info); }
int stqr_get_range(stqr_client *c, stqr_object_id id, stqr_u64 off, stqr_u64 len, void **data, size_t *n, stqr_info *info) { return get(c,id,1,off,len,data,n,info); }
static int write_payload(stqr_client *c, unsigned op, stqr_object_id id, stqr_u64 off, const void *data, size_t n, const stqr_options *opt, stqr_info *info, stqr_u64 *start) {
    struct buf b = {0}, r = {0}; stqr_u8 hash[32]; int err;
    if (!c || !info || (n && !data) || n > STQR_BUFFER_LIMIT || (op == 0x103 && n > ~(stqr_u64)0-off)) return -EINVAL;
    reference(c, &b, id); if (op == 0x103) number(&b, off, 8);
    if ((err = options(&b, opt))) goto out;
    if ((err = transfer_digest(c->capabilities, data, n, hash))) goto out;
    number(&b, n > SQ_CHUNK, 1); number(&b, n, 8); put(&b, hash, 32); blob(&b, n > SQ_CHUNK ? NULL : data, n > SQ_CHUNK ? 0 : n);
    if (b.err) { err = b.err; goto out; }
    if (n <= SQ_CHUNK) { err = request(c, op, &b, opt->request_id, 1+!!opt->accepted, &r, NULL); }
    else {
        /* Replay a fully rejected upload with the same logical request ID.
         * Unknown transport outcomes retain the common EINPROGRESS contract. */
        err=request_payload(c,op,&b,opt->request_id,1+!!opt->accepted,&r,NULL,data,n,hash);
    }
    if (!err) {
        info_decode(&r, info);
        if (op == 0x104) { stqr_u64 at = readnum(&r, 8); if (start) *start = at; }
        if (op == 0x103) { if (readnum(&r, 8) != off || readnum(&r, 8) != n || readnum(&r, 8) != info->length) r.err = -EPROTO; }
        err = done(&r); if (!err) err = accept_info(c, info);
    }
out:
    if (err == -EPROTO || err == -EBADMSG) broken_error(c,err);
    drop(&b); drop(&r); return err;
}
static int encrypted_mutate_sync(stqr_client *,stqr_object_id,unsigned,stqr_u64,
                                 const void *,size_t,const stqr_options *,stqr_info *,stqr_u64 *);
static int metadata_write(stqr_client *,unsigned,stqr_object_id,stqr_u64,const stqr_options *,stqr_info *);
static int sq_cipher_compare_guard(const stqr_options *public_options,
                                   const void *wire,size_t wire_n,
                                   size_t base_at,size_t base_n,
                                   stqr_options *raw){
    size_t begin=base_at,end=base_at+base_n;
    if(public_options->has_compare&&public_options->compare_size){
        size_t first=(size_t)(public_options->compare_offset/SQ_PLAIN_BLOCK);
        size_t last=(size_t)((public_options->compare_offset+public_options->compare_size-1)/SQ_PLAIN_BLOCK);
        size_t at=first*SQ_CIPHER_BLOCK,until=(last+1)*SQ_CIPHER_BLOCK;
        if(until>wire_n)until=wire_n;
        if(!base_n||at<begin)begin=at;
        if(until>end)end=until;
    }
    if(end<begin||end-begin>SQ_CHUNK||end>wire_n)return -E2BIG;
    raw->has_compare=end>begin;
    raw->compare_offset=begin;
    raw->compare=raw->has_compare?(const stqr_u8 *)wire+begin:NULL;
    raw->compare_size=end-begin;
    return 0;
}
static int sq_aligned_range_fast(const stqr_options *o,stqr_u64 off,size_t n){
    return o&&n&&o->has_length&&!o->absent&&!o->has_compare&&
           !(off%SQ_PLAIN_BLOCK)&&!(n%SQ_PLAIN_BLOCK)&&
           off<=o->length&&n<=o->length-off;
}
static int encrypted_aligned_put_range(stqr_client *c,stqr_object_id id,
                                       stqr_u64 off,const void *payload,size_t n,
                                       const stqr_options *o,stqr_info *info){
    stqr_u64 wire_length=0;int err=sq_cipher_length(o->length,&wire_length);
    if(err)return err;
    size_t blocks=n/SQ_PLAIN_BLOCK;
    if(blocks>(SIZE_MAX-n)/SQ_FRAME_OVERHEAD)return -E2BIG;
    size_t patch_n=n+blocks*SQ_FRAME_OVERHEAD;
    if(patch_n>STQR_BUFFER_LIMIT)return -E2BIG;
    stqr_u8 *patch=sq_alloc(patch_n);if(!patch)return -ENOMEM;
    for(size_t block=0;block<blocks;block++){
        err=sq_frame_crypt(&c->crypto,id.bytes,off/SQ_PLAIN_BLOCK+block,
                           (const stqr_u8 *)payload+block*SQ_PLAIN_BLOCK,
                           SQ_PLAIN_BLOCK,patch+block*SQ_CIPHER_BLOCK,0);
        if(err)break;
    }
    if(!err){stqr_options raw=*o;raw.length=wire_length;
        c->crypto_internal=1;
        err=write_payload(c,0x103,id,off/SQ_PLAIN_BLOCK*SQ_CIPHER_BLOCK,
                          patch,patch_n,&raw,info,NULL);
        c->crypto_internal=0;
        if(!err){stqr_u64 clear_length=0;
            err=sq_plain_length(info->length,&clear_length);
            if(!err)info->length=clear_length;}
    }
    sq_secret_free(patch,patch_n);return err;
}
int stqr_put(stqr_client *c, stqr_object_id id, const void *p, size_t n, const stqr_options *o, stqr_info *i) {
    if(c&&c->encrypted&&!c->crypto_internal){
        stqr_u8 *wire=NULL;size_t wire_length=0;int err;
        if(!c->encryption_ready||!o)return -EOPNOTSUPP;
        if(o->has_compare||o->has_length)return encrypted_mutate_sync(c,id,3,0,p,n,o,i,NULL);
        err=sq_encrypt_value(&c->crypto,id.bytes,p,n,&wire,&wire_length);
        if(err)return err;
        c->crypto_internal=1;
        err=write_payload(c,0x102,id,0,wire,wire_length,o,i,NULL);
        c->crypto_internal=0;
        sq_secret_free(wire,wire_length);
        if(!err)i->length=n;
        return err;
    }
    return write_payload(c,0x102,id,0,p,n,o,i,NULL);
}
static int encrypted_mutate_sync(stqr_client *c,stqr_object_id id,unsigned kind,
                                 stqr_u64 off,const void *payload,size_t n,
                                 const stqr_options *o,stqr_info *info,stqr_u64 *start){
    void *wire=NULL;size_t wire_n=0,old_n=0,new_n=0,patch_n=0;
    stqr_u8 *plain=NULL,*next=NULL,*patch=NULL;
    stqr_info old_info={0};stqr_options opt;int err,raw_conflict=0,retried=0;
    if(!c||!o||!info||(n&&!payload)||!c->encryption_ready||
       (o->has_compare&&o->compare_size&&!o->compare))return -EINVAL;
    stqr_id public_request=c->crypto_retry_depth?c->crypto_retry_original:o->request_id;
    if(kind==0&&!c->crypto_retry_depth&&sq_append_attempt_present(c,public_request))return -ESTALE;
    c->crypto_internal=1;err=get(c,id,0,0,0,&wire,&wire_n,&old_info);c->crypto_internal=0;
    if(err==-ENOENT){err=0;wire=NULL;wire_n=0;}
    else if(err)goto done;
    if(wire){err=sq_decrypt_value(&c->crypto,id.bytes,wire,wire_n,&plain,&old_n);if(err)goto done;}
    if((o->absent&&wire)||(o->has_length&&o->length!=old_n)||
       (o->has_compare&&(o->compare_offset>old_n||o->compare_size>old_n-o->compare_offset||
        (o->compare_size&&memcmp(plain+(size_t)o->compare_offset,o->compare,o->compare_size))))){
        c->status=412;err=-EAGAIN;goto done;
    }
    if(kind==0)off=old_n;
    if(kind!=2 && n>~(stqr_u64)0-off){err=-EINVAL;goto done;}
    if(kind==2){if(off>STQR_BUFFER_LIMIT){err=-E2BIG;goto done;}new_n=(size_t)off;}
    else if(kind==3){if(n>STQR_BUFFER_LIMIT){err=-E2BIG;goto done;}new_n=n;}
    else{
        if(off>STQR_BUFFER_LIMIT||n>STQR_BUFFER_LIMIT-off){err=-E2BIG;goto done;}
        new_n=old_n;if(new_n<off+n)new_n=(size_t)off+n;
    }
    next=sq_alloc(new_n?new_n:1);if(!next){err=-ENOMEM;goto done;}
    memset(next,0,new_n);if(old_n){size_t copy=old_n<new_n?old_n:new_n;if(copy)memcpy(next,plain,copy);}
    if(kind!=2&&n)memcpy(next+(size_t)off,payload,n);
    opt=*o;opt.has_length=wire && o->has_length;opt.length=wire_n;
    opt.has_compare=0;opt.compare=NULL;opt.compare_size=0;
    opt.absent=!wire;
    if(kind==3 && wire){err=sq_cipher_compare_guard(o,wire,wire_n,0,0,&opt);if(err)goto done;}
    if(kind==2){
        err=sq_encrypt_value(&c->crypto,id.bytes,next,new_n,&patch,&patch_n);
        if(err)goto done;
        if(!wire){
            c->crypto_internal=1;
            err=write_payload(c,0x102,id,0,patch,patch_n,&opt,info,NULL);
            c->crypto_internal=0;
        }else if(wire_n<=2U*SQ_CHUNK && patch_n<=2U*SQ_CHUNK){
            c->crypto_internal=1;
            err=stqr_cas(c,id,1,0,wire,wire_n,patch,patch_n,&opt,info);
            c->crypto_internal=0;
        }else{
            /* A large truncate keeps every intermediate ciphertext valid.
             * First retain full frames, then append/replace the final frame. */
            size_t block=new_n/SQ_PLAIN_BLOCK;
            size_t target_frame=block*SQ_CIPHER_BLOCK;
            size_t keep=(new_n%SQ_PLAIN_BLOCK)?target_frame:target_frame;
            if(new_n<SQ_PLAIN_BLOCK)keep=SQ_CIPHER_BLOCK;
            if(new_n>old_n){
                size_t first=old_n/SQ_PLAIN_BLOCK;
                size_t cipher_off=first*SQ_CIPHER_BLOCK;
                size_t guard_at=(wire_n-1)/SQ_CIPHER_BLOCK*SQ_CIPHER_BLOCK;
                opt.has_length=1;opt.length=wire_n;opt.absent=0;
                err=sq_cipher_compare_guard(o,wire,wire_n,guard_at,wire_n-guard_at,&opt);
                if(err)goto done;
                c->crypto_internal=1;
                err=write_payload(c,0x103,id,cipher_off,patch+cipher_off,
                                  patch_n-cipher_off,&opt,info,NULL);
                c->crypto_internal=0;
                goto mutated;
            }
            if(keep>wire_n){err=-EBADMSG;goto done;}
            size_t guard_at=target_frame<wire_n?target_frame:wire_n-SQ_CIPHER_BLOCK;
            size_t guard_n=wire_n-guard_at;if(guard_n>SQ_CIPHER_BLOCK)guard_n=SQ_CIPHER_BLOCK;
            opt.has_length=1;opt.length=wire_n;opt.absent=0;
            err=sq_cipher_compare_guard(o,wire,wire_n,guard_at,guard_n,&opt);
            if(err)goto done;
            c->crypto_internal=1;
            err=metadata_write(c,0x105,id,keep,&opt,info);
            c->crypto_internal=0;
            if(err)goto done;
            if(keep!=patch_n){
                stqr_options final=*o;
                err=stqr_request_id(&final.request_id);if(err)goto done;
                final.has_length=1;final.length=keep;final.absent=0;
                final.has_compare=new_n<SQ_PLAIN_BLOCK;
                final.compare_offset=0;final.compare=wire;
                final.compare_size=final.has_compare?SQ_CIPHER_BLOCK:0;
                if(new_n<SQ_PLAIN_BLOCK){
                    c->crypto_internal=1;
                    err=write_payload(c,0x102,id,0,patch,patch_n,&final,info,NULL);
                    c->crypto_internal=0;
                }else{
                    size_t tail=patch_n-keep;
                    c->crypto_internal=1;
                    err=write_payload(c,0x103,id,keep,patch+keep,tail,&final,info,NULL);
                    c->crypto_internal=0;
                }
            }
        }
    }else if(kind==3){
        err=sq_encrypt_value(&c->crypto,id.bytes,next,new_n,&patch,&patch_n);
        if(err)goto done;
        c->crypto_internal=1;err=write_payload(c,0x102,id,0,patch,patch_n,&opt,info,NULL);c->crypto_internal=0;
    }else if(!n){*info=old_info;err=0;}
    else{
        size_t first=(size_t)(off/SQ_PLAIN_BLOCK);
        size_t last=(size_t)((off+n-1)/SQ_PLAIN_BLOCK);
        if(new_n>old_n&&first>old_n/SQ_PLAIN_BLOCK)first=old_n/SQ_PLAIN_BLOCK;
        size_t wire_off=first*SQ_CIPHER_BLOCK;
        for(size_t block=first;block<=last;block++){
            size_t block_n=new_n-block*SQ_PLAIN_BLOCK;
            if(block_n>SQ_PLAIN_BLOCK)block_n=SQ_PLAIN_BLOCK;
            patch_n+=block_n+SQ_FRAME_OVERHEAD;
        }
        patch=sq_alloc(patch_n);if(!patch){err=-ENOMEM;goto done;}
        size_t at=0;
        for(size_t block=first;block<=last;block++){
            size_t block_n=new_n-block*SQ_PLAIN_BLOCK;
            if(block_n>SQ_PLAIN_BLOCK)block_n=SQ_PLAIN_BLOCK;
            err=sq_frame_crypt(&c->crypto,id.bytes,block,next+block*SQ_PLAIN_BLOCK,
                               block_n,patch+at,0);
            if(err)goto done;
            at+=block_n+SQ_FRAME_OVERHEAD;
        }
        size_t old_patch_n=wire&&wire_off<wire_n?wire_n-wire_off:0;
        if(old_patch_n>patch_n)old_patch_n=patch_n;
        if(kind==0&&!c->crypto_retry_depth){err=sq_append_attempt_record(c,public_request);if(err)goto done;}
        c->crypto_internal=1;
        if(wire && old_patch_n==patch_n){
            opt.has_length=o->has_length;opt.length=wire_n;
            err=sq_cipher_compare_guard(o,wire,wire_n,0,0,&opt);
            if(err){c->crypto_internal=0;goto done;}
            err=stqr_cas(c,id,0,wire_off,(stqr_u8 *)wire+wire_off,
                         patch_n,patch,patch_n,&opt,info);
        }else{
            opt.has_length=!!wire;opt.length=wire_n;
            if(wire){
                size_t guard_at=(wire_n-1)/SQ_CIPHER_BLOCK*SQ_CIPHER_BLOCK;
                err=sq_cipher_compare_guard(o,wire,wire_n,guard_at,wire_n-guard_at,&opt);
                if(err){c->crypto_internal=0;goto done;}
            }
            err=write_payload(c,0x103,id,wire_off,patch,patch_n,&opt,info,NULL);
        }
        c->crypto_internal=0;
        raw_conflict=err==-EAGAIN&&c->status==412;
        if(kind==0&&!err)sq_append_attempt_forget(c,public_request);
    }
mutated:
    if(raw_conflict&&c->crypto_retry_depth<8){
        stqr_options retry=*o;
        int id_err=stqr_request_id(&retry.request_id);
        if(!id_err){
            if(!c->crypto_retry_depth)c->crypto_retry_original=public_request;
            c->crypto_retry_depth++;
            retried=1;
            err=encrypted_mutate_sync(c,id,kind,kind==0?0:off,payload,n,&retry,info,start);
            c->crypto_retry_depth--;
        }else err=id_err;
    }
    if(kind==0&&!err)sq_append_attempt_forget(c,public_request);
    if(!err&&!retried){
        if(kind==0||kind==1){stqr_u64 actual=0;
            err=sq_plain_length(info->length,&actual);
            if(!err)info->length=actual;
        }else info->length=new_n;
        if(!err&&start)*start=off;
    }
done:
    if(patch)sq_secret_free(patch,patch_n);
    if(next)sq_secret_free(next,new_n);
    if(plain)sq_secret_free(plain,old_n);
    if(wire)sq_free(wire);
    return err;
}
int stqr_put_range(stqr_client *c, stqr_object_id id, stqr_u64 off, const void *p, size_t n, const stqr_options *o, stqr_info *i) {
    if(c&&c->encrypted&&!c->crypto_internal&&sq_aligned_range_fast(o,off,n)){
        if(!p||!i)return -EINVAL;
        return encrypted_aligned_put_range(c,id,off,p,n,o,i);
    }
    if(c&&c->encrypted&&!c->crypto_internal)return encrypted_mutate_sync(c,id,1,off,p,n,o,i,NULL);
    return write_payload(c,0x103,id,off,p,n,o,i,NULL);
}
int stqr_append(stqr_client *c, stqr_object_id id, const void *p, size_t n, const stqr_options *o, stqr_info *i, stqr_u64 *start) {
    if (!start) return -EINVAL;
    if(c&&c->encrypted&&!c->crypto_internal)return encrypted_mutate_sync(c,id,0,0,p,n,o,i,start);
    return write_payload(c,0x104,id,0,p,n,o,i,start);
}
static int metadata_write(stqr_client *c, unsigned op, stqr_object_id id, stqr_u64 len, const stqr_options *o, stqr_info *info) {
    struct buf b = {0}, r = {0}; int err;
    if (!c || (op == 0x105 && !info)) return -EINVAL;
    reference(c, &b, id); if (op == 0x105) number(&b, len, 8);
    err = options(&b, o);
    if (!err) err = request(c, op, &b, o->request_id, 1+!!o->accepted, &r, NULL);
    if (!err) {
        if (op == 0x105) info_decode(&r, info);
        err = done(&r); if (!err && info) err = accept_info(c, info);
    }
    drop(&b); drop(&r); return err;
}
int stqr_trunc(stqr_client *c, stqr_object_id id, stqr_u64 len, const stqr_options *o, stqr_info *info) {
    if(c&&c->encrypted&&!c->crypto_internal)return encrypted_mutate_sync(c,id,2,len,NULL,0,o,info,NULL);
    return metadata_write(c,0x105,id,len,o,info);
}
int stqr_delete(stqr_client *c, stqr_object_id id, const stqr_options *o) {
    if(c&&c->encrypted){int err;
        if(!c->encryption_ready||!o||o->has_compare||o->has_length)return -EOPNOTSUPP;
        c->crypto_internal=1;
        err=metadata_write(c,0x106,id,0,o,NULL);
        c->crypto_internal=0;
        return err;
    }
    return metadata_write(c,0x106,id,0,o,NULL);
}
int stqr_cas(stqr_client *c, stqr_object_id id, unsigned scope, stqr_u64 off, const void *expected, size_t en, const void *replacement, size_t rn, const stqr_options *o, stqr_info *info) {
    struct buf b = {0}, r = {0}; int err;
    if (!c || !info || !o || scope > 1 || (en && !expected) || (rn && !replacement) || (scope == 0 && en != rn) || (scope == 1 && off) || rn > ~(stqr_u64)0-off) return -EINVAL;
    if(c->encrypted&&!c->crypto_internal){
        void *wire=NULL;size_t wire_n=0,plain_n=0,next_n=0;
        stqr_u8 *plain=NULL,*next=NULL,*next_wire=NULL;size_t next_wire_n=0;
        stqr_info old_info;int raw_conflict=0;
        if(!c->encryption_ready||o->has_compare||o->has_length)return -EOPNOTSUPP;
        err=0;
        if(o->absent || !take_wire(c,id,scope,off,expected,en,&wire,&wire_n,&plain,&plain_n)){
            c->crypto_internal=1;
            err=get(c,id,0,0,0,&wire,&wire_n,&old_info);
            c->crypto_internal=0;
            if(err==-ENOENT && o->absent && scope==1){err=0;plain_n=0;}
            else if(err)return err;
            else {err=sq_decrypt_value(&c->crypto,id.bytes,wire,wire_n,&plain,&plain_n);if(err)goto encrypted_cas_done;}
        }
        if(scope==1){
            if((!o->absent && (plain_n!=en || (en&&memcmp(plain,expected,en)))) ||
               (o->absent && wire)){c->status=412;err=-EAGAIN;goto encrypted_cas_done;}
            next_n=rn;next=(stqr_u8 *)replacement;
        }else{
            if(!wire || off>plain_n || en>plain_n-off || (en&&memcmp(plain+(size_t)off,expected,en))){c->status=412;err=-EAGAIN;goto encrypted_cas_done;}
            if(!en){*info=old_info;info->length=plain_n;err=0;goto encrypted_cas_done;}
            next_n=plain_n;next=sq_alloc(next_n?next_n:1);
            if(!next){err=-ENOMEM;goto encrypted_cas_done;}
            memcpy(next,plain,next_n);if(rn)memcpy(next+(size_t)off,replacement,rn);
            size_t first=(size_t)(off/SQ_PLAIN_BLOCK);
            size_t last=(size_t)((off+en-1)/SQ_PLAIN_BLOCK);
            size_t wire_off=first*SQ_CIPHER_BLOCK;
            size_t wire_end=(last+1)*SQ_CIPHER_BLOCK;
            if(wire_end>wire_n)wire_end=wire_n;
            size_t patch_n=wire_end-wire_off,at=0;
            stqr_u8 *patch=sq_alloc(patch_n);
            if(!patch){err=-ENOMEM;goto encrypted_cas_done;}
            for(size_t block=first;block<=last;block++){
                size_t block_n=plain_n-block*SQ_PLAIN_BLOCK;
                if(block_n>SQ_PLAIN_BLOCK)block_n=SQ_PLAIN_BLOCK;
                err=sq_frame_crypt(&c->crypto,id.bytes,block,
                                   next+block*SQ_PLAIN_BLOCK,block_n,patch+at,0);
                if(err)break;
                at+=block_n+SQ_FRAME_OVERHEAD;
            }
            if(!err&&at!=patch_n)err=-EBADMSG;
            if(!err){
                c->crypto_internal=1;
                err=stqr_cas(c,id,0,wire_off,(stqr_u8 *)wire+wire_off,
                             patch_n,patch,patch_n,o,info);
                c->crypto_internal=0;
                raw_conflict=err==-EAGAIN&&c->status==412;
                if(!err){stqr_u64 actual=0;
                    err=sq_plain_length(info->length,&actual);
                    if(!err)info->length=actual;}
            }
            sq_secret_free(patch,patch_n);
            goto encrypted_cas_done;
        }
        err=sq_encrypt_value(&c->crypto,id.bytes,next,next_n,&next_wire,&next_wire_n);
        if(err)goto encrypted_cas_done;
        if(wire_n>2U*SQ_CHUNK || next_wire_n>2U*SQ_CHUNK){err=-E2BIG;goto encrypted_cas_done;}
        c->crypto_internal=1;
        err=stqr_cas(c,id,1,0,wire,wire_n,next_wire,next_wire_n,o,info);
        c->crypto_internal=0;
        raw_conflict=err==-EAGAIN&&c->status==412;
        if(!err)info->length=next_n;
encrypted_cas_done:
        if(raw_conflict&&c->crypto_retry_depth<8){
            stqr_options retry=*o;int id_err=stqr_request_id(&retry.request_id);
            if(!id_err){c->crypto_retry_depth++;
                err=stqr_cas(c,id,scope,off,expected,en,replacement,rn,&retry,info);
                c->crypto_retry_depth--;
            }else err=id_err;
        }
        if(scope==0 && next)sq_secret_free(next,next_n);
        if(next_wire)sq_secret_free(next_wire,next_wire_n);
        if(plain)sq_secret_free(plain,plain_n);
        if(wire)sq_free(wire);
        return err;
    }
    if (en > (c->encrypted&&c->crypto_internal?2U*SQ_CHUNK:SQ_CHUNK) || rn > (c->encrypted&&c->crypto_internal?2U*SQ_CHUNK:SQ_CHUNK)) return -EINVAL;
    reference(c, &b, id); number(&b, scope, 1); number(&b, off, 8); err = options(&b, o);
    if (!err) {
        blob(&b, expected, en); blob(&b, replacement, rn);
        err = request(c, 0x108, &b, o->request_id, 1+!!o->accepted, &r, NULL);
    }
    if (!err) { info_decode(&r, info); err = done(&r); if (!err) err = accept_info(c, info); }
    drop(&b); drop(&r); return err;
}

void stqr_set_update_handler(stqr_client *c, stqr_update_handler handler, void *arg) {
    if (c) { c->update = handler; c->update_arg = arg; }
}
stqr_u64 stqr_capabilities(const stqr_client *c) { return c ? c->capabilities : 0; }
static int poll_active(stqr_client *c, unsigned ms) {
    struct buf m = {0}; unsigned opcode, kind; int err;
    if (!c || !c->socket) return -ENOTCONN;
    int retry=async_retry_progress(c);if(retry)return retry;
    ms=async_retry_wait(c,ms);
    struct sq_receive *r=receive_state(c);
    if(r->started&&c->timeout){stqr_u64 elapsed=sq_now_ms()-r->progressed;unsigned left=elapsed>=c->timeout?0:c->timeout-(unsigned)elapsed;if(ms>left)ms=left;}
    err = sq_wait(c->socket, ms);
    /* A signal can interrupt the wait before any byte is consumed. The socket
     * and its in-flight mutations still belong to this session; closing it
     * here would turn a local cancellation into an unknown write outcome. */
    if(err==-EINTR)return err;
    if(err<0){broken_error(c,err);return err;}
    if(!err){retry=async_retry_progress(c);if(retry)return retry;}
    if(!err&&(!r->started||!c->timeout||sq_now_ms()-r->progressed<c->timeout))return 0;
    /* At expiry try available bytes before declaring timeout: arrival may race
     * readiness. Otherwise an idle owner needs no extra transport worker. */
    err = frame_recv(c, &m, 1);
    if(err==2){drop(&m);return 0;}
    /* A local interruption leaves the partially received frame in r. */
    if(err==-EINTR){drop(&m);return err;}
    /* A consumed Ping/Pong is progress too. Event-driven callers drain until
     * poll returns zero; reporting idle here strands any reply already queued
     * behind the control frame until some unrelated socket event arrives. */
    if (err == 1) { drop(&m); return 1; }
    if (!err) {
        if (readnum(&m, 1) != 1) m.err = -EPROTO;
        kind = (unsigned)readnum(&m, 1); opcode = (unsigned)readnum(&m, 2);
        const stqr_u8 *id = take(&m, 16);
        if (m.err) err = -EPROTO;
        else if (kind == 3 && (opcode == 0x112 || opcode == 0x113 || opcode == 0x11a)) err = dispatch_update(c, opcode, &m);
        else { err = async_dispatch(c,kind,opcode,id,&m); if (!err) err=-EPROTO; else if (err>0) err=0; }
    }
    drop(&m);
    if (err) { broken_error(c,err); return err; }
    return 1;
}
int stqr_poll(stqr_client *c,unsigned ms) {
    stqr_u64 start=sq_now_ms();
    if (!c) return -EINVAL;
    async_sync_progress(c);
    if(c->retiring){int failed=0,err=drain_retirements(c,&failed);if(err&&failed)return err;}

    if (!c->channels) return poll_active(c,ms);
    for (;;) {
        struct sq_channel *s,*original=c->active;
        int result=0,err=0,open=0,interrupted=0;
        save_channel(c);
        for (s=c->channels;s;s=s->next) {
            int n;
            if (!s->socket) continue; /* A failed new owner has no live subscriptions. */
            open=1;
            load_channel(c,s); n=poll_active(c,0); save_channel(c);
            /* One failed owner must not strand another already-readable owner
             * after its socket edge was coalesced with this sweep. Retain the
             * first failure ticket for the caller's reconnect, never active. */
            if(n==-EINTR){interrupted=1;continue;}
            if(n<0){s->receive_error=n;continue;}
            result|=n>0;
        }
        load_channel(c,original);
        /* Reporting is not acknowledgement: a caller may already be dialing
         * another failed owner. Retain each slot's notification until its own
         * successful socket replacement, then wake this same event loop. */
        for(s=c->channels;s;s=s->next)if(s->receive_error){
            err=s->receive_error;c->failed_owner.client=c->scope_client;c->failed_owner.owner=s->owner_id;break;
        }
        if (!open&&!err) return -ENOTCONN;
        /* Error reporting must not consume the only readable notification for
         * healthy owners. Their next buffered frame still needs another finite
         * sweep even while this failed owner is reconnecting. Idle error-only
         * sweeps do not re-arm, so an offline owner cannot cause a busy loop. */
        if(err && result && c->readable)c->readable(c->readable_arg);
        if (err || result || interrupted || sq_now_ms()-start>=ms) {
            if (err) return err;
            if (result) return result;
            return interrupted?-EINTR:0;
        }
        err=sq_pause(1); if (err) return err;
    }
}
static int subscribe(stqr_client *c, stqr_object_id id, stqr_id sid,
                   int ranged, stqr_u64 offset, stqr_u64 length,
                   const stqr_u64 *resume, void **data, size_t *actual,
                   stqr_info *info, stqr_u64 *cursor, unsigned op, int write) {
    struct buf b = {0}, r = {0}; struct download stream = {0}; stqr_id rid = {{0}};
    const stqr_u8 *p, *digest, *payload; stqr_u8 hash[32]; size_t n;
    stqr_u64 total, expected; unsigned mode; int err;
    struct sq_binding *pending = NULL;
    if (!data || !actual || !info || !cursor) return -EINVAL;
    *data = NULL; *actual = 0; *cursor = 0;
    if (!c || zero(sid.bytes, 16) || length > ~(stqr_u64)0-offset) return -EINVAL;
    if (*binding_slot(c,sid)) return -EBUSY;
    if (!(c->capabilities & STQR_CAP_SUBSCRIPTIONS)) return -EOPNOTSUPP;
    if (op == 0x123 || op == 0x124) {
        pending=sq_alloc(sizeof(*pending));
        if (!pending) return -ENOMEM;
        pending->id=sid;pending->invalidate=(op == 0x123);pending->pending=1;
        pending->exclusive=write;pending->object=id;
        pending->channel=c->active;pending->scope_session=c->scope_session;
        {unsigned slot=binding_bucket(sid);pending->next=c->bindings[slot];c->bindings[slot]=pending;}
    }
    reference(c, &b, id); put(&b, sid.bytes, 16); number(&b, !!ranged, 1);
    number(&b, offset, 8); number(&b, length, 8); number(&b, !!resume, 1);
    if (resume) number(&b, *resume, 8);
    if(op==0x124)number(&b,!!write,1);
    err = request(c, op, &b, rid, 0, &r, &stream);
    if (op == 0x123 || op == 0x124) {
        pending=*binding_slot(c,sid);
        if (!err && !pending) err=-ESTALE;
    }
    if (err) goto out;
    p = take(&r, 16);
    if (p && memcmp(p, sid.bytes, 16)) r.err = -EPROTO;
    *cursor = readnum(&r, 8); info_decode(&r, info);
    mode = (unsigned)readnum(&r, 1); total = readnum(&r, 8);
    digest = mode == 2 ? NULL : take(&r, 32); payload = readblob(&r, &n);
    expected = info->length;
    if (ranged) expected = offset < expected ? (length < expected-offset ? length : expected-offset) : 0;
    if (done(&r) || !*cursor || total != expected || mode > 2 || (mode == 2 && !(c->capabilities & STQR_CAP_DIGEST_TRAILER))) { err = -EPROTO; goto out; }
    if (total > STQR_BUFFER_LIMIT) { err = -E2BIG; goto out; }
    if (!mode) {
        if (stream.started || n != total) { err = -EPROTO; goto out; }
        err = transfer_digest(c->capabilities, payload, n, hash);
        if (err) goto out;
        if (memcmp(hash, digest, 32)) { err = -EBADMSG; goto out; }
        put(&stream.data, payload, n); err = stream.data.err;
    } else if (n || !stream.ended || total != stream.length || stream.digest_trailer != (mode == 2) || (mode == 1 && memcmp(digest, stream.digest, 32))) err = -EPROTO;
    if (!err) err = accept_info(c, info);
    if (!err) err=ensure_channel(c);
    if (!err && pending && pending->invalidated) err=-ESTALE;
    if (!err && pending) {
        pending->grant=*cursor;pending->pending=0;pending->channel=c->active;pending->scope_session=c->scope_session;
    } else if (!err) {
        struct sq_binding *binding=sq_alloc(sizeof(*binding));
        if (!binding) err=-ENOMEM;
        else { unsigned slot=binding_bucket(sid);
            binding->exclusive=write;binding->object=id;binding->grant=*cursor;
            binding->id=sid; binding->channel=c->active; binding->scope_session=c->scope_session;
            binding->next=c->bindings[slot]; c->bindings[slot]=binding; }
    }
    if (!err) { *data = stream.data.p; *actual = stream.data.n; stream.data.p = NULL; }
out:
    if (err && pending && *binding_slot(c,sid)==pending) unlink_binding(c,binding_slot(c,sid));
    /* An incomplete snapshot must not leave an invisible descriptor behind. */
    if (err && err != -ESTALE && c->socket && (c->status < 300 || err == -EPROTO || err == -EBADMSG)) broken_error(c,err);
    drop(&b); drop(&r); drop(&stream.data); return err;
}
int stqr_subscribe(stqr_client *c, stqr_object_id id, stqr_id sid,
                   int ranged, stqr_u64 offset, stqr_u64 length,
                   const stqr_u64 *resume, void **data, size_t *actual,
                   stqr_info *info, stqr_u64 *cursor) {
    if(c&&c->encrypted&&!c->crypto_internal){
        void *wire=NULL;size_t wire_n=0,plain_n=0;stqr_u8 *plain=NULL;int err;
        if(!data||!actual||!info||!cursor)return -EINVAL;
        *data=NULL;*actual=0;
        c->crypto_internal=1;
        err=subscribe(c,id,sid,0,0,0,resume,&wire,&wire_n,info,cursor,0x110,0);
        c->crypto_internal=0;
        if(err)return err;
        err=sq_decrypt_value(&c->crypto,id.bytes,wire,wire_n,&plain,&plain_n);
        sq_free(wire);
        if(err)return err;
        info->length=plain_n;
        if(!ranged){*data=plain;*actual=plain_n;return 0;}
        size_t start=offset<plain_n?(size_t)offset:plain_n;
        size_t count=plain_n-start;if(count>length)count=(size_t)length;
        void *part=sq_alloc(count?count:1);
        if(!part){sq_secret_free(plain,plain_n);return -ENOMEM;}
        if(count)memcpy(part,plain+start,count);
        sq_secret_free(plain,plain_n);*data=part;*actual=count;return 0;
    }
    return subscribe(c,id,sid,ranged,offset,length,resume,data,actual,info,cursor,0x110,0);
}
int stqr_invalidate(stqr_client *c, stqr_object_id id, stqr_id sid,
                    int ranged, stqr_u64 offset, stqr_u64 length,
                    const stqr_u64 *resume, void **data, size_t *actual,
                    stqr_info *info, stqr_u64 *cursor) {
    if(c&&c->encrypted&&!c->crypto_internal){
        void *wire=NULL;size_t wire_n=0,plain_n=0;stqr_u8 *plain=NULL;int err;
        if(!data||!actual||!info||!cursor)return -EINVAL;
        *data=NULL;*actual=0;
        c->crypto_internal=1;
        err=subscribe(c,id,sid,0,0,0,resume,&wire,&wire_n,info,cursor,0x123,0);
        c->crypto_internal=0;
        if(err)return err;
        err=sq_decrypt_value(&c->crypto,id.bytes,wire,wire_n,&plain,&plain_n);
        sq_free(wire);if(err)return err;
        info->length=plain_n;
        if(!ranged){*data=plain;*actual=plain_n;return 0;}
        size_t start=offset<plain_n?(size_t)offset:plain_n;
        size_t count=plain_n-start;if(count>length)count=(size_t)length;
        void *part=sq_alloc(count?count:1);
        if(!part){sq_secret_free(plain,plain_n);return -ENOMEM;}
        if(count)memcpy(part,plain+start,count);
        sq_secret_free(plain,plain_n);*data=part;*actual=count;return 0;
    }
    return subscribe(c,id,sid,ranged,offset,length,resume,data,actual,info,cursor,0x123,0);
}
int stqr_share(stqr_client *c, stqr_object_id id, stqr_id sid, int write,
               void **data, size_t *size, stqr_info *info, stqr_u64 *generation) {
    if (!c || !(c->capabilities & STQR_CAP_SHARE)) return -EOPNOTSUPP;
    if (!data || !size || !info || !generation) return -EINVAL;
    if (!c->encrypted)
        return subscribe(c,id,sid,0,0,0,NULL,data,size,info,generation,0x124,write);
    void *wire=NULL;
    size_t n=0;
    stqr_u8 *plain=NULL;
    c->crypto_internal=1;
    int err=subscribe(c,id,sid,0,0,0,NULL,&wire,&n,info,generation,0x124,write);
    c->crypto_internal=0;
    if (err) return err;
    err=sq_decrypt_value(&c->crypto,id.bytes,wire,n,&plain,size);
    sq_free(wire);
    if (err) { stqr_unsubscribe(c,sid); return err; }
    *data=plain; info->length=*size;
    return 0;
}
int stqr_share_release(stqr_client *c, stqr_id sid, stqr_u64 generation,
                       int dirty, const void *data, size_t size) {
    struct buf body={0}, reply={0};
    stqr_id rid={{0}};
    stqr_u8 digest[32], *wire=NULL;
    if (!c || (!data && size) || (!dirty && size) || size>SQ_CHUNK) return -EINVAL;
    struct sq_binding *binding=*binding_slot(c,sid);
    if (!binding || !binding->exclusive || binding->grant!=generation ||
        binding->scope_session!=binding->channel->scope_session) return -ESTALE;
    save_channel(c);
    load_channel(c,binding->channel);
    put(&body,sid.bytes,16);number(&body,generation,8);number(&body,!!dirty,1);
    int err=0;
    if (dirty) {
        if (c->encrypted) {
            err=sq_encrypt_value(&c->crypto,binding->object.bytes,data,size,&wire,&size);
            if (err) goto out;
            data=wire;
        }
        err=transfer_digest(c->capabilities,data,size,digest);
        if (err) goto out;
        put(&body,digest,32);blob(&body,data,size);
    }
    c->crypto_internal=1;
    err=stqr_request_id(&rid);
    if (err) { c->crypto_internal=0; goto out; }
    err=request(c,0x125,&body,rid,dirty,&reply,NULL);
    c->crypto_internal=0;
    if (!err) err=done(&reply);
    if (!err && *binding_slot(c,sid)) unlink_binding(c,binding_slot(c,sid));
out:
    sq_free(wire);drop(&body);drop(&reply);
    return err;
}
int stqr_unsubscribe(stqr_client *c, stqr_id sid) {
    struct buf b = {0}, r = {0}; stqr_id rid = {{0}}; int err;
    if (!c || zero(sid.bytes, 16)) return -EINVAL;
    struct sq_binding *binding=*binding_slot(c,sid);
    if (binding) { save_channel(c); load_channel(c,binding->channel); }
    put(&b, sid.bytes, 16); err = request(c, 0x111, &b, rid, 0, &r, NULL);
    if (!err) err = done(&r);
    if (!err) {
        struct sq_binding **at=binding_slot(c,sid);
        if (*at) unlink_binding(c,at);
    }
    drop(&b); drop(&r); return err;
}


/* Drain only pending nodes, not the binding book. A pre-submit local error
 * leaves the healthy socket, unrelated requests and this queue untouched.
 * Partial/unknown sends still break the owner and retain normal lost-prefix
 * semantics. Callers must not turn a deferred local error into transport loss. */
static int drain_retirements(stqr_client *c,int *failed) {
    struct sq_channel *original;int err=0;
    *failed=0;
    if(c->retire_draining)return 0;
    c->retire_draining=1;save_channel(c);original=c->active;
    while(c->retiring){
        struct sq_binding *b=c->retiring;struct buf body={0};stqr_id rid={{0}};int submitted=0;
        if(b->channel)load_channel(c,b->channel);
        if(!c->socket){unlink_binding(c,binding_slot(c,b->id));continue;}
        err=stqr_request_id(&rid);
        if(!err){put(&body,b->id.bytes,16);err=message_send_tracked(c,0,0x111,rid,&body,&submitted);}
        drop(&body);
        if(err){if(submitted){*failed=1;broken_error(c,err);}break;}
        unlink_binding(c,binding_slot(c,b->id));
    }
    save_channel(c);if(original)load_channel(c,original);
    c->retire_draining=0;return err;
}
int stqr_unsubscribe_discard(stqr_client *c, stqr_id sid) {
    struct sq_binding *binding;int failed;
    if (!c || zero(sid.bytes,16)) return -EINVAL;
    binding=*binding_slot(c,sid);
    if(!binding)return 0; /* Already retired or forgotten with its owner. */
    if(!((binding->channel&&binding->channel!=c->active?binding->channel->capabilities:c->capabilities)&STQR_CAP_SUBSCRIPTIONS))return -EOPNOTSUPP;
    if(!binding->retire_prev){
        binding->retire_next=c->retiring;binding->retire_prev=&c->retiring;
        if(c->retiring)c->retiring->retire_prev=&binding->retire_next;
        c->retiring=binding;
    }
    return drain_retirements(c,&failed);
}


static int merge_pending(stqr_commit_mark *out,const stqr_commit_mark *mark) {
    if(!mark->sequence)return 0;
    if(out->sequence&&memcmp(out->boot.bytes,mark->boot.bytes,16)){memset(out,0,sizeof(*out));return -EOPNOTSUPP;}
    if(out->sequence<mark->sequence)*out=*mark;
    return 0;
}
static int pending_active(stqr_client *c, stqr_commit_mark *out) {
    int err;
    if (!c || !out) return -EINVAL;
    if (c->durability_lost) return -ESTALE;
    memset(out,0,sizeof(*out));err=merge_pending(out,&c->pending_mark);
    if(!err)err=merge_pending(out,&c->detached_mark);
    for(struct sq_prefix *p=c->detached_extra;p&&!err;p=p->next)err=merge_pending(out,&p->mark);
    return err;
}
int stqr_pending_mark(stqr_client *c,stqr_commit_mark *out) {
    struct sq_channel *s;int err=0;
    if (!c || !out) return -EINVAL;
    if (!c->channels) return pending_active(c,out);
    save_channel(c);memset(out,0,sizeof(*out));
    for (s=c->channels;s&&!err;s=s->next) {
        if(s->lost)return -ESTALE;
        err=merge_pending(out,&s->pending);
        if(!err)err=merge_pending(out,&s->detached);
        for(struct sq_prefix *p=s->detached_extra;p&&!err;p=p->next)err=merge_pending(out,&p->mark);
    }
    return err;
}

static int sync_through_active(stqr_client *c, const stqr_commit_mark *mark, stqr_commit_mark *durable) {
    struct buf b = {0}, r = {0}; stqr_id rid = {{0}}; int err;
    if (!c || !mark || !durable || !mark->sequence || zero(mark->boot.bytes,16)) return -EINVAL;
    if (c->durability_lost) return -ESTALE;
    put(&b,c->bucket.bytes,16); put(&b,mark->boot.bytes,16); number(&b,mark->sequence,8);
    err = request(c,0x119,&b,rid,0,&r,NULL);
    if (!err) err = decode_mark(&r,durable);
    if (!err && (memcmp(durable->boot.bytes,mark->boot.bytes,16) || durable->sequence < mark->sequence)) err = -EPROTO;
    if (!err) note_active(c,durable);
    drop(&b); drop(&r); return err;
}
int stqr_sync_through(stqr_client *c,const stqr_commit_mark *mark,stqr_commit_mark *durable) {
    struct sq_channel *s,*original;
    int err;
    if (!c || !mark || !durable) return -EINVAL;
    if (!c->channels) return sync_through_active(c,mark,durable);
    save_channel(c); original=c->active;
    for (s=c->channels;s;s=s->next)
        if (!memcmp(s->pending.boot.bytes,mark->boot.bytes,16) || !memcmp(s->synced.boot.bytes,mark->boot.bytes,16) || prefix_contains(s->detached,s->detached_extra,mark->boot.bytes)) { load_channel(c,s); break; }
    err=sync_through_active(c,mark,durable); save_channel(c); load_channel(c,original);
    return err;
}
static int sync_active(stqr_client *c) {
    stqr_commit_mark mark,durable;int err;
    if(c->durability_lost)return -ESTALE;
    while(c->detached_mark.sequence){mark=c->detached_mark;err=sync_through_active(c,&mark,&durable);if(err)return err;}
    mark=c->pending_mark;if(!mark.sequence)return 0;
    return sync_through_active(c,&mark,&durable);
}

struct async_sync_wait { int done,error; };
static void sync_async_complete(void *arg,int error,int status,void *data,size_t n,const stqr_info *info) {
    struct async_sync_wait *w=arg;(void)status;(void)n;(void)info;sq_free(data);w->error=error;w->done=1;
}
int stqr_sync(stqr_client *c) {
    struct async_sync_wait wait;struct sq_channel *s,*original;
    int result;unsigned budget;stqr_u64 started,cut;
    if(!c)return -EINVAL;
    budget=c->timeout;started=sq_now_ms();cut=c->async_sequence;
    for(;;) {
        memset(&wait,0,sizeof(wait));
        /* Join the same logical prefix on each attempt. A transport retry is
         * safe only for known ACKs: unknown mutations remain latched below. */
        result=async_connection_sync_cut(c,sync_async_complete,&wait,cut,0,budget?started+budget:0);
        if(!result) {
            while(!wait.done) {
                result=stqr_poll(c,c->timeout);
                /* Drain every owner before the stack completion expires. */
                if(result<0 && !wait.done)broken_error(c,result);
            }
            result=wait.error;
        }
        if(result!=-ECONNRESET && result!=-ENOTCONN && result!=-EPIPE && result!=-ETIMEDOUT)break;
        if(any_lost(c) || !budget)break;
        save_channel(c);original=c->active;
        /* Retain every boot-qualified mark. Reconnect alone proves nothing;
         * the next explicit barrier must obtain proof for the old prefixes. */
        for(s=c->channels;s;s=s->next) {
            if(s->socket)continue;
            stqr_u64 elapsed=sq_now_ms()-started;
            if(elapsed>=budget){result=-ETIMEDOUT;break;}
            c->timeout=budget-(unsigned)elapsed;
            load_channel(c,s);result=reconnect_active(c);save_channel(c);
            if(result)break;
        }
        load_channel(c,original);
        if(s)break;
        stqr_u64 elapsed=sq_now_ms()-started;
        if(elapsed>=budget){result=-ETIMEDOUT;break;}
        c->timeout=budget-(unsigned)elapsed;
    }
    c->timeout=budget;return result;
}

static int decode_space(struct buf *r, stqr_space *space) {
    stqr_space out={0};int err;
    out.used=readnum(r,8);out.total=readnum(r,8);
    out.free=readnum(r,8);out.available=readnum(r,8);
    out.quota=readnum(r,8);out.quota_limited=boolean(r);
    err=done(r);
    if(!err && (out.free>out.total || out.used!=out.total-out.free || out.available>out.free))err=-EPROTO;
    if(!err)*space=out;
    return err;
}
int stqr_bucket_space(stqr_client *c, stqr_space *space) {
    struct buf b={0},r={0};stqr_id rid;int err;
    if(!c || !space)return -EINVAL;
    err=stqr_request_id(&rid);if(err)return err;
    put(&b,c->bucket.bytes,16);
    err=request(c,0x11b,&b,rid,0,&r,NULL);
    if(!err)err=decode_space(&r,space);
    drop(&b);drop(&r);return err;
}

static void note_active(stqr_client *c, const stqr_commit_mark *mark) {
    if (!c || !mark || c->durability_lost) return;
    prefix_retire(&c->detached_mark,&c->detached_extra,&c->detached_count,mark);
    if (!memcmp(c->pending_mark.boot.bytes,mark->boot.bytes,16) && c->pending_mark.sequence <= mark->sequence)
        memset(&c->pending_mark,0,sizeof(c->pending_mark));
    if (!memcmp(c->synced_mark.boot.bytes,mark->boot.bytes,16) && c->synced_mark.sequence > mark->sequence) return;
    c->synced_mark = *mark;
}

void stqr_note_durable(stqr_client *c,const stqr_commit_mark *mark) {
    struct sq_channel *s,*original;
    if (!c || !mark) return;
    if (!c->channels) { note_active(c,mark); return; }
    save_channel(c); original=c->active;
    for (s=c->channels;s;s=s->next)
        if (!memcmp(s->pending.boot.bytes,mark->boot.bytes,16) || !memcmp(s->synced.boot.bytes,mark->boot.bytes,16) || prefix_contains(s->detached,s->detached_extra,mark->boot.bytes)) {
            load_channel(c,s); note_active(c,mark); save_channel(c);
        }
    load_channel(c,original);
}

/* A captured fence owns separate, bounded control sessions. Waiting never uses
 * the original client's socket or mutable owner state, so object I/O and update
 * delivery may continue. Capture/apply still follow that client's normal lock. */
struct sq_fence_entry {
    stqr_client *client;
    stqr_commit_mark target, durable;
    int active, confirmed;
};
struct stqr_fence {
 struct sq_fence_entry entries[SQ_FENCE_LIMIT];
 unsigned count, targets, active[SQ_FENCE_LIMIT];
};
static int fence_capture_owner(stqr_fence *f, const stqr_client *source,
                               const char *host, const char *authority, unsigned port,
                               stqr_commit_mark target, int lost) {
    struct sq_fence_entry *e = NULL;
    unsigned i;
    if (lost) return -ESTALE;
    if (!target.sequence) return 0;
    for (i=0;i<f->count;i++)
        if (!strcmp(f->entries[i].client->authority,authority) &&
            (!f->entries[i].active || !memcmp(f->entries[i].target.boot.bytes,target.boot.bytes,16)) &&
            !memcmp(f->entries[i].client->bucket.bytes,source->bucket.bytes,16) &&
            f->entries[i].client->authorization_len==source->authorization_len &&
            (!source->authorization_len || !memcmp(f->entries[i].client->authorization,source->authorization,source->authorization_len))) {
            e=&f->entries[i]; break;
        }
    if (!e) {
        if (f->count<SQ_FENCE_LIMIT) e=&f->entries[f->count++];
        else {
            for (i=0;i<f->count;i++) if (!f->entries[i].active) { e=&f->entries[i]; break; }
            if (!e) return -ENOSPC;
            stqr_close(e->client); memset(e,0,sizeof(*e));
        }
        e->client=sq_alloc(sizeof(*e->client));
        if (!e->client) { /* Keep every retained cache entry well formed. */
            unsigned index=(unsigned)(e-f->entries);
            memmove(e,e+1,(f->count-index-1)*sizeof(*e)); f->count--; return -ENOMEM;
        }
        memcpy(e->client->host,host,sizeof(e->client->host));
        memcpy(e->client->authority,authority,sizeof(e->client->authority));
        e->client->port=port; e->client->timeout=source->timeout;
        e->client->bucket=source->bucket;
        e->client->capabilities=source->capabilities;
        memcpy(e->client->format,source->format,sizeof(e->client->format));
        e->client->authorization=sq_alloc(source->authorization_len+1);
        if (!e->client->authorization) {
            unsigned index=(unsigned)(e-f->entries); stqr_close(e->client);
            memmove(e,e+1,(f->count-index-1)*sizeof(*e)); f->count--; return -ENOMEM;
        }
        if(source->authorization_len)memcpy(e->client->authorization,source->authorization,source->authorization_len);
        e->client->authorization_len=source->authorization_len;
    }
    if (e->active) {
        if (memcmp(e->target.boot.bytes,target.boot.bytes,16)) return -ESTALE;
        if (e->target.sequence>=target.sequence) return 0;
    } else f->active[f->targets++]=(unsigned)(e-f->entries);
    e->target=target; e->active=1; e->confirmed=0;
    memset(&e->durable,0,sizeof(e->durable));
    return 0;
}
int stqr_fence_reset(stqr_fence **out) {
    unsigned i; stqr_fence *f;
    if (!out) return -EINVAL;
    if (!*out) { *out=sq_alloc(sizeof(**out)); if (!*out) return -ENOMEM; }
    f=*out; f->targets=0;
    for (i=0;i<f->count;i++) { f->entries[i].active=0; f->entries[i].confirmed=0; }
    return 0;
}
static int fence_capture_prefixes(stqr_fence *f,const stqr_client *c,const char *host,const char *authority,unsigned port,stqr_commit_mark pending,stqr_commit_mark detached,struct sq_prefix *extra,int lost) {
    int err=fence_capture_owner(f,c,host,authority,port,pending,lost);
    if(!err)err=fence_capture_owner(f,c,host,authority,port,detached,lost);
    for(;extra&&!err;extra=extra->next)err=fence_capture_owner(f,c,host,authority,port,extra->mark,lost);
    return err;
}
int stqr_fence_add(stqr_client *c, stqr_fence *f) {
    if(c&&c->unknown_count)return -ESTALE;
    struct sq_channel *s; int err=0;
    if (!c || !f) return -EINVAL;
    if (!c->channels)
        return fence_capture_prefixes(f,c,c->host,c->authority,c->port,c->pending_mark,c->detached_mark,c->detached_extra,c->durability_lost);
    save_channel(c);
    for(s=c->channels;s&&!err;s=s->next)
        err=fence_capture_prefixes(f,c,s->host,s->authority,s->port,s->pending,s->detached,s->detached_extra,s->lost);
    return err;
}

int stqr_fence_capture(stqr_client *c, stqr_fence **out) {
    int err;
    if (!c || !out) return -EINVAL;
    err=stqr_fence_reset(out);
    return err?err:stqr_fence_add(c,*out);
}
unsigned stqr_fence_count(const stqr_fence *f) { return f?f->targets:0; }
int stqr_fence_wait_one(stqr_fence *f, unsigned target) {
    struct sq_fence_entry *e; int err;
    if (!f || target>=f->targets) return -EINVAL;
    e=&f->entries[f->active[target]];
    if (e->confirmed) return 0;
    err=e->client->socket?0:stqr_reconnect(e->client);
    if (!err) err=stqr_sync_through(e->client,&e->target,&e->durable);
    /* A barrier is idempotent, even after an unknown transport outcome. */
    if (err==-ENOTCONN || err==-ECONNRESET || err==-EPIPE || err==-ETIMEDOUT) {
        err=stqr_reconnect(e->client);
        if (!err) err=stqr_sync_through(e->client,&e->target,&e->durable);
    }
    e->confirmed=!err;
    return err;
}
int stqr_fence_wait(stqr_fence *f) {
    unsigned i; int first=0;
    if (!f) return 0;
    for (i=0;i<f->targets;i++) {
        int err=stqr_fence_wait_one(f,i);
        if (!first) first=err;
    }
    return first;
}
void stqr_fence_apply(stqr_client *c, const stqr_fence *f) {
    unsigned i;
    if (!c || !f) return;
    for (i=0;i<f->count;i++)
        if (f->entries[i].active && f->entries[i].confirmed &&
            !memcmp(f->entries[i].client->bucket.bytes,c->bucket.bytes,16))
            stqr_note_durable(c,&f->entries[i].durable);
}
void stqr_fence_close(stqr_fence *f) {
    unsigned i;
    if (!f) return;
    for (i=0;i<f->count;i++) stqr_close(f->entries[i].client);
    sq_secret_free(f,sizeof(*f));
}

#include "async.c"
