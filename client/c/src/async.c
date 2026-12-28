/* SPDX-License-Identifier: GPL-3.0-only */
/* Included by core.c. One caller/event loop owns framing, while callbacks and
 * request identities let arbitrarily ordered completions progress independently.
 * No worker thread, second connection per request, or response sorting exists. */
struct sq_unknown {
    struct sq_unknown *next;
    struct sq_async *allocation;
    struct sq_channel *owner,*reconciled_owner;
    stqr_id id,node,cluster,process,epoch,socket_id;
    stqr_object_id object;
    stqr_commit_mark reconciled_mark;
    struct buf body;
    size_t memory_cost;
    unsigned op;
    stqr_u64 reconciled_sequence,reconciled_session;
    int reconciled;
    stqr_u64 capabilities;
};
struct sq_async {
    struct sq_async *next;
    struct sq_unknown retained;
    size_t memory_cost;
    struct sq_channel *channel;
    stqr_id id, subscription;
    stqr_id sent_node,sent_cluster,sent_process,sent_epoch,sent_socket;
    stqr_u64 sent_capabilities;
    stqr_u64 *cursor;
    stqr_space *space;
    stqr_object_page *page;
    stqr_u32 *permissions;
    stqr_u64 *append_start;
    stqr_object_id object;
    unsigned op, wire_op, redirects, temporary;
    stqr_u64 offset, length, sequence, cut;
    stqr_u64 retry_at, retry_deadline, reply_deadline;
    int mutation, fire, error, status, transport_failed, ranged;
    stqr_commit_mark mark, receipt_mark;
    struct buf body;
    struct download stream;
    stqr_transport_scope *scope;
    stqr_u64 sent_session;
    stqr_completion complete;
    void *arg;
};
struct async_sync_proof {
    struct async_sync_proof *next;
    struct sq_channel *owner;
    stqr_commit_mark mark;
};
struct async_sync_group {
    struct async_sync_group *next;
    stqr_client *client;stqr_completion complete;void *arg;
    stqr_u64 cut;
    unsigned pending;int error,status,recover;
    stqr_u64 deadline;
    struct async_sync_proof *proofs;
};
static void async_sync_done(void *,int,int,void *,size_t,const stqr_info *);
static void async_sync_free(struct async_sync_group *g) {
    while(g->proofs){struct async_sync_proof *p=g->proofs;g->proofs=p->next;sq_free(p);}
    sq_free(g);
}
static int async_sync_transport_error(int error) {
    return error==-ECONNRESET||error==-ENOTCONN||error==-EPIPE||error==-ETIMEDOUT;
}
/* Preserve a failed barrier's exact known receipt, never its empty socket
 * cut. Generic failed-owner reconnect supplies a replacement; only then may a
 * boot-qualified BucketSync prove this old prefix. No mutation is replayed. */
static int async_sync_recover(stqr_client *c,struct sq_async *p,int error,int status) {
    if(p->complete!=async_sync_done||!async_sync_transport_error(error)||status||
       c->closing||any_lost(c))return 0;
    struct async_sync_group *g=p->arg;
    if(!g->recover)return 0;
    if(!p->mark.sequence)return 1; /* No uncertain write and no unproved receipt. */
    for(struct async_sync_proof *proof=g->proofs;proof;proof=proof->next)
        if(proof->owner==p->channel&&!memcmp(proof->mark.boot.bytes,p->mark.boot.bytes,16)) {
            if(proof->mark.sequence<p->mark.sequence)proof->mark=p->mark;
            return 1;
        }
    struct async_sync_proof *proof=sq_alloc(sizeof(*proof));if(!proof)return 0;
    proof->owner=p->channel;proof->mark=p->mark;proof->next=g->proofs;g->proofs=proof;
    return 1;
}
/* SPDX-License-Identifier: GPL-3.0-only */
/* Included after sq_async is complete. This is bounded future-request state,
 * not an outcome journal: original callbacks remain EINPROGRESS. A verified
 * restart can permit proving CURRENT state, never historical CAS success. */
#define SQ_MUTATION_MEMORY (64U << 20)
#define SQ_RECONCILE_RESERVE (8U << 20)
static int unknown_noop_matches(const struct sq_unknown *,const struct sq_async *);
static int unknown_body_equal(const struct buf *a,const struct buf *b) {
    return a->n>=80&&a->n==b->n&&!memcmp(a->p,b->p,48)&&!memcmp(a->p+80,b->p+80,a->n-80);
}
static struct sq_unknown *unknown_find(stqr_client *c,stqr_id id) {
    for(struct sq_unknown *u=c->unknown;u;u=u->next)if(!memcmp(u->id.bytes,id.bytes,16))return u;
    return NULL;
}
static int unknown_quiet(const struct sq_unknown *u,const struct sq_channel *s) {
    if(!s || !(s->capabilities&STQR_CAP_RESTART_RECONCILIATION) ||
       memcmp(u->node.bytes,s->node.bytes,16) || memcmp(u->cluster.bytes,s->cluster.bytes,16) ||
       memcmp(u->epoch.bytes,s->write_epoch.bytes,16) || zero(s->process_boot.bytes,16))return 0;
    if(memcmp(u->process.bytes,s->process_boot.bytes,16))return s->write_epoch_resumed;
    /* A drained connection only permits guarded whole-object CAS recovery.
     * It is neither evidence of success nor a durability acknowledgement. */
    return (s->capabilities&STQR_CAP_SOCKET_DRAIN) && u->op==0x108 &&
        u->body.n>80 && u->body.p[80]==1 && !zero(u->socket_id.bytes,16) &&
        !memcmp(u->socket_id.bytes,s->drained.bytes,16);
}
static int unknown_visibility_allowed(stqr_client *c) {
    for(struct sq_unknown *u=c->unknown;u;u=u->next)
        if(!u->reconciled && !memcmp(u->node.bytes,c->node.bytes,16) &&
           !memcmp(u->cluster.bytes,c->cluster.bytes,16) &&
           (!memcmp(u->process.bytes,c->process_boot.bytes,16) || !unknown_quiet(u,c->active)))return 0;
    return 1;
}
/* A new accepted whole-object CAS compares against the live image. A
 * still-running owner may finish an old request, so keep its object blocked.
 * This never replays an uncertain request or retires its durability obligation. */
static int guarded_full_cas(stqr_client *c,const struct sq_async *p) {
    if(p->op!=0x108 || p->mutation!=2 || p->body.n<=80 || p->body.p[80]!=1 ||
       !accepted_visibility_enabled(c) || !(c->capabilities&STQR_CAP_RESTART_RECONCILIATION) ||
       zero(c->process_boot.bytes,16))return 0;
    struct sq_unknown *prior=unknown_find(c,p->id);
    if(prior)return unknown_quiet(prior,c->active) &&
        (unknown_body_equal(&prior->body,&p->body) || unknown_noop_matches(prior,p));
    for(struct sq_unknown *u=c->unknown;u;u=u->next) {
        if(memcmp(u->object.bytes,p->object.bytes,32))continue;
        if(memcmp(u->node.bytes,c->node.bytes,16)||memcmp(u->cluster.bytes,c->cluster.bytes,16)||
           !memcmp(u->process.bytes,c->process_boot.bytes,16))return 0;
    }
    return 1;
}
static int unknown_blocks(stqr_client *c) {
    for(struct sq_unknown *u=c->unknown;u;u=u->next)if(!u->reconciled)return 1;
    return 0;
}
static int unknown_channel_pending(stqr_client *c,struct sq_channel *s) {
    for(struct sq_unknown *u=c->unknown;u;u=u->next)if(u->owner==s||u->reconciled_owner==s)return 1;
    return 0;
}
static void unknown_drop_all(stqr_client *c) {
    while(c->unknown){struct sq_unknown *u=c->unknown;c->unknown=u->next;drop(&u->body);sq_free(u->allocation);}
    c->unknown_count=0;c->unknown_bytes=0;
}
static void unknown_cover(stqr_client *c,struct sq_channel *s,stqr_u64 sequence,stqr_u64 session) {
    struct sq_unknown **at=&c->unknown;
    while(*at){struct sq_unknown *u=*at;
        if(u->reconciled&&u->reconciled_owner==s&&u->reconciled_session==session&&u->reconciled_sequence<=sequence){
            *at=u->next;c->unknown_count--;c->unknown_bytes-=u->memory_cost;drop(&u->body);sq_free(u->allocation);
        }else at=&u->next;
    }
}
/* On legacy/identity failure, retain the existing permanent lost
 * latch. Retention reuses the already admitted request allocation. Only the request-owned body moves; no callback, arg, scope-output or
 * download pointer is retained after the original completion returns. */
static void unknown_confirm(stqr_client *c,struct sq_channel *owner,const stqr_commit_mark *mark) {
    struct sq_unknown **at=&c->unknown;
    while(*at){struct sq_unknown *u=*at;
        if(u->reconciled&&u->reconciled_mark.sequence&&owner&&
           !memcmp(u->node.bytes,owner->node.bytes,16)&&!memcmp(u->cluster.bytes,owner->cluster.bytes,16)&&
           !memcmp(u->reconciled_mark.boot.bytes,mark->boot.bytes,16)&&u->reconciled_mark.sequence<=mark->sequence){
            *at=u->next;c->unknown_count--;c->unknown_bytes-=u->memory_cost;drop(&u->body);sq_free(u->allocation);
        }else at=&u->next;
    }
}
static int unknown_record(stqr_client *c,struct sq_async *p) {
    if(!(p->sent_capabilities&STQR_CAP_RESTART_RECONCILIATION)||zero(p->sent_node.bytes,16)||zero(p->sent_cluster.bytes,16)||zero(p->sent_process.bytes,16)||zero(p->sent_epoch.bytes,16))return -1;
    struct sq_unknown *u=unknown_find(c,p->id);
    if(u){
        if(!((u->op==p->op&&unknown_body_equal(&u->body,&p->body))||unknown_noop_matches(u,p)))return -1;
    }else{
        u=&p->retained;u->allocation=p;u->memory_cost=p->memory_cost;
        u->id=p->id;u->object=p->object;u->op=p->op;u->body=p->body;memset(&p->body,0,sizeof(p->body));
        u->next=c->unknown;c->unknown=u;c->unknown_count++;c->unknown_bytes+=u->memory_cost;
    }
    u->capabilities=p->sent_capabilities;u->owner=p->channel;u->node=p->sent_node;u->cluster=p->sent_cluster;u->socket_id=p->sent_socket;u->process=p->sent_process;u->epoch=p->sent_epoch;
    /* A retry whose response is also lost may still execute in its NEW
     * process. Do not retain an earlier process's quiescence certificate. */
    u->reconciled=0;u->reconciled_owner=NULL;memset(&u->reconciled_mark,0,sizeof(u->reconciled_mark));return 0;
}
/* Decode only a complete owned desired image. A full PUT can establish NEW
 * desired state after quiescence through a guarded no-op CAS; it is never
 * replayed unconditionally. Range writes lack a proven final object length. */
static int unknown_cas_image(const struct sq_unknown *u,const stqr_u8 **image,size_t *n) {
    struct buf b=u->body;size_t ignored;
    if((u->op!=0x108&&u->op!=0x102)||b.n<83)return -EOPNOTSUPP;
    b.pos=80;
    if(u->op==0x108 && (readnum(&b,1)!=1||readnum(&b,8)))return -EOPNOTSUPP;
    if(boolean(&b))readnum(&b,8);
    boolean(&b);
    if(boolean(&b)){readnum(&b,8);readblob(&b,&ignored);}
    if(u->op==0x108){readblob(&b,&ignored);*image=readblob(&b,n);}
    else {
        if(readnum(&b,1)!=0)return -EOPNOTSUPP;
        stqr_u64 length=readnum(&b,8);
        *image=readblob(&b,n);
        if(b.err||length!=*n)return -EOPNOTSUPP;
    }
    return done(&b)?-EOPNOTSUPP:0;
}
static int unknown_noop_matches(const struct sq_unknown *u,const struct sq_async *p) {
    const stqr_u8 *image,*expected,*replacement;size_t n,en,rn;
    if(p->op!=0x108||memcmp(u->id.bytes,p->id.bytes,16)||u->body.n<48||p->body.n<48||memcmp(u->body.p,p->body.p,48)||unknown_cas_image(u,&image,&n))return 0;
    struct buf b=p->body;b.pos=80;
    if(b.n<89||readnum(&b,1)!=1||readnum(&b,8)||!boolean(&b)||readnum(&b,8)!=n||boolean(&b)||boolean(&b))return 0;
    expected=readblob(&b,&en);replacement=readblob(&b,&rn);
    return !done(&b)&&en==n&&rn==n&&!memcmp(expected,image,n)&&!memcmp(replacement,image,n);
}
static void unknown_note_success(stqr_client *c,struct sq_async *p) {
    if(!accepted_visibility_enabled(c))return;
    for(struct sq_unknown *u=c->unknown;u;u=u->next){
        if(!unknown_quiet(u,p->channel)||memcmp(u->object.bytes,p->object.bytes,32))continue;
        int matches=0;
        if(p->op==0x108&&!memcmp(u->id.bytes,p->id.bytes,16))matches=(u->op==p->op&&unknown_body_equal(&u->body,&p->body))||unknown_noop_matches(u,p);
        if(matches){u->reconciled=1;u->reconciled_owner=p->channel;u->reconciled_sequence=p->sequence;u->reconciled_session=p->sent_session;u->reconciled_mark=p->receipt_mark;}
    }
}
unsigned stqr_uncertain_pending(const stqr_client *c){return c?c->unknown_count:0;}

static int unknown_admission(stqr_client *c,unsigned op,stqr_id id,struct buf *body,int mutation) {
    if(!mutation||!(c->capabilities&STQR_CAP_RESTART_RECONCILIATION))return 0;
    size_t cost=sizeof(struct sq_async);
    if(body->n>(SQ_MUTATION_MEMORY-cost-128)/2)return -ENOBUFS;
    cost+=body->n*2+128;
    size_t limit=SQ_MUTATION_MEMORY-SQ_RECONCILE_RESERVE;
    struct sq_unknown *u=unknown_find(c,id);
    if(u){
        struct sq_async proof={.op=op,.id=id,.body=*body};
        if(!((u->op==op&&unknown_body_equal(&u->body,body))||unknown_noop_matches(u,&proof)))return -ESTALE;
    }
    if(u && (u->op==0x102||u->op==0x103||u->op==0x106)) {
        struct sq_async proof={.op=op,.id=id,.body=*body};
        if(!unknown_noop_matches(u,&proof))return -ESTALE;
    }
    if(u&&unknown_quiet(u,c->active)){
        struct sq_async probe={.op=op,.id=id,.body=*body};
        if(unknown_body_equal(&u->body,body)||unknown_noop_matches(u,&probe))limit=SQ_MUTATION_MEMORY;
    }
    if(c->mutation_bytes>limit||c->unknown_bytes>limit-c->mutation_bytes||cost>limit-c->mutation_bytes-c->unknown_bytes)return -ENOBUFS;
    return 0;
}

static unsigned async_hash(const stqr_u8 *id) {
    return (unsigned)(id[0]^id[5]^id[10]^id[15])&63;
}
static struct sq_async *async_find(stqr_client *c,const stqr_u8 *id) {
    struct sq_async *p;
    if (!id) return NULL;
    for (p=c->async[async_hash(id)];p;p=p->next)
        if (!memcmp(p->id.bytes,id,16)) return p;
    return NULL;
}
static void async_remove(stqr_client *c,struct sq_async *p) {
    struct sq_async **at=&c->async[async_hash(p->id.bytes)];
    while (*at && *at!=p) at=&(*at)->next;
    if (*at) { *at=p->next; c->async_count--; if(p->mutation)c->mutation_bytes-=p->memory_cost; }
}
static void async_free(struct sq_async *p) {
    drop(&p->body);drop(&p->stream.data);
    if(p->retained.allocation){
        /* Keep only the embedded owned uncertainty record. All caller-owned
         * callback, scope and output pointers expire with original completion. */
        p->complete=NULL;p->arg=NULL;p->scope=NULL;p->cursor=NULL;p->space=NULL;p->next=NULL;p->channel=NULL;
        return;
    }
    sq_free(p);
}
static void async_sync_progress(stqr_client *c);
static void async_sync_cancel(stqr_client *c,struct sq_channel *channel,int error);
static void async_finish(stqr_client *c,struct sq_async *p,int error,int status,
                         void *data,size_t n,const stqr_info *info) {
    stqr_completion cb=p->complete;void *arg=p->arg;
    stqr_request_owner saved_owner=c->completing_owner;
    c->completing_owner.client=c->scope_client;c->completing_owner.owner=p->channel?p->channel->owner_id:0;
    if(p->scope) {
        memset(p->scope,0,sizeof(*p->scope));
        if(!error && p->channel==c->active && c->socket && p->sent_session &&
           p->sent_session==c->scope_session && (c->capabilities&STQR_CAP_ORDERED_MUTATION_PUSH)) {
            p->scope->client=c->scope_client;p->scope->session=p->sent_session;
        }
    }
    if(async_sync_recover(c,p,error,status)){error=0;status=200;}
    async_remove(c,p);async_free(p);
    if (cb) cb(arg,error,status,data,n,info);
    else sq_free(data);
    c->completing_owner=saved_owner;
    async_sync_progress(c);
}
static void async_fail(stqr_client *c,struct sq_channel *channel,int error) {
    unsigned i;
    /* A replacement ConnectionSync only covers its new socket. An accepted
     * reply's boot-qualified mark still identifies the old, known prefix:
     * retain it for SyncThrough on the caller's next EXPLICIT sync. Reconnect,
     * read/write and close never initiate persistence. Unknown mutation
     * outcomes are different: no later empty connection fence can certify
     * whether those operations were admitted, so their uncertainty stays
     * latched even if normal filesystem visibility can subsequently recover. */
    if (channel==c->active) {
        if ((c->capabilities&STQR_CAP_CONNECTION_SYNC) && c->pending_mark.sequence) {
            if(prefix_retain(&c->detached_mark,&c->detached_extra,&c->detached_count,&c->pending_mark))c->durability_lost=1;
            memset(&c->pending_mark,0,sizeof(c->pending_mark));
        }
    } else if (channel && (channel->capabilities&STQR_CAP_CONNECTION_SYNC) && channel->pending.sequence) {
        if(prefix_retain(&channel->detached,&channel->detached_extra,&channel->detached_count,&channel->pending))channel->lost=1;
        memset(&channel->pending,0,sizeof(channel->pending));
    }
    for (i=0;i<64;i++)
        for (struct sq_async *p=c->async[i];p;p=p->next)
            if (p->channel==channel && (p->mutation || p->fire)) {
                if(p->body.lookup && !p->fire)continue;
                /* No-ACK callers still need the failed submission surfaced at sync. */
                if(p->body.lookup || unknown_record(c,p)) {
                    if (channel) channel->lost=1;
                    if (channel==c->active) c->durability_lost=1;
                }
            }
    if (channel==c->active && channel && c->durability_lost) channel->lost=1;
    async_sync_cancel(c,channel,error);
    for (i=0;i<64;i++) {
        struct sq_async *p=c->async[i],*next;
        while(p) {
            next=p->next;
            if (p->channel==channel) {
                async_finish(c,p,p->mutation&&!p->body.lookup?-EINPROGRESS:error,0,NULL,0,NULL);
            }
            p=next;
        }
    }
}
static int async_channel_pending(stqr_client *c,struct sq_channel *channel) {
    unsigned i;struct sq_async *p;
    for(i=0;i<64;i++)for(p=c->async[i];p;p=p->next)if(p->channel==channel)return 1;
    return 0;
}
unsigned stqr_async_pending(const stqr_client *c) {
    if(!c)return 0;
    unsigned count=c->async_count;
    for(const struct async_sync_group *g=c->sync_waiting;g;g=g->next)count++;
    return count;
}
void stqr_set_readable_handler(stqr_client *c,void (*ready)(void *),void *arg) {
    struct sq_channel *s;
    if(!c)return;
    c->readable=ready;c->readable_arg=arg;
    if(!c->channels) {if(c->socket)sq_set_readable(c->socket,ready,arg);return;}
    save_channel(c);
    for(s=c->channels;s;s=s->next)if(s->socket)sq_set_readable(s->socket,ready,arg);
}
/* A request can stall before the first byte or between stream messages.
 * Keep its wakeup on the existing owner socket, even when other requests
 * are submitted on that socket. A fire-and-forget write expects no reply
 * after its optional routing lookup. */
static void async_expect_reply(stqr_client *c,struct sq_async *p) {
    if(!c->readable || !c->timeout || (p->fire && !p->body.lookup))return;
    p->reply_deadline=sq_now_ms()+c->timeout;
    async_arm_deadline(c);
}
static int async_send(stqr_client *c,struct sq_async *p) {
    struct buf wrapped={0};struct buf *body=&p->body;
    int err,submitted=0;
    if(body->lookup) {
        /* Only the bucket and wire object ID go to the seed. Keep the
         * logical request queued until poll dispatches its MAP_GET reply. */
        struct buf query={.p=body->p,.n=48};
        err=ensure_channel(c);if(err)return err;
        p->channel=c->active;p->wire_op=0x10b;
        err=message_send_tracked(c,1,p->wire_op,p->id,&query,&submitted);
        p->transport_failed=err&&submitted;
        if(!err)async_expect_reply(c,p);
        return err;
    }
    if(p->mutation>1)c->accepted_visibility=1;
    if(p->mutation && any_lost(c) && !accepted_visibility_after_loss(c,p->op,p->mutation) &&
       !guarded_full_cas(c,p))return -ESTALE;
    if(p->mutation>1 && !(c->capabilities&STQR_CAP_DURABILITY))return -EOPNOTSUPP;
    err=ensure_channel(c);if(err)return err;
    /* A redirect may reach an older peer after the original negotiation. Such
     * a peer cannot certify a no-ACK prefix; surface this instead of returning
     * a false successful legacy fence. */
    if(p->fire && !(c->capabilities&STQR_CAP_CONNECTION_SYNC))return -EOPNOTSUPP;
    p->wire_op=p->op;
    if(p->mutation>1 && (c->capabilities&STQR_CAP_DURABILITY)) {
        if(body->n<80)return -EINVAL;
        put(&wrapped,body->p,80);number(&wrapped,p->op,2);put(&wrapped,body->p+80,body->n-80);
        body=&wrapped;p->wire_op=0x118;
    }
    stqr_request_owner owner;err=stqr_current_owner(c,&owner);if(err){drop(&wrapped);return err;}
    p->channel=c->active;p->sent_session=c->scope_session;
    p->sent_node=c->node;p->sent_cluster=c->cluster;p->sent_socket=c->socket_id;p->sent_process=c->process_boot;p->sent_epoch=c->write_epoch;p->sent_capabilities=c->capabilities;
    if(p->channel->submitted<p->sequence)p->channel->submitted=p->sequence;
    err=message_send_tracked(c,p->fire?0:1,p->wire_op,p->id,body,&submitted);
    drop(&wrapped);save_channel(c);
    if(err) {
        if(!submitted)return err;
        p->transport_failed=1;
        if(p->mutation&&unknown_record(c,p))c->durability_lost=1;
        return p->mutation?-EINPROGRESS:err;
    }
    async_expect_reply(c,p);
    return 0;
}
static int async_submit_scoped(stqr_client *c,unsigned op,struct buf *body,stqr_id id,
                        stqr_object_id object,int mutation,int fire,
                        stqr_u64 off,stqr_u64 len,stqr_completion cb,void *arg,stqr_transport_scope *scope) {
    struct sq_async *p;unsigned h;int err;
    if(encrypted_object_wire_forbidden(c,op))return -EOPNOTSUPP;
    if(c&&c->retiring){int failed=0;err=drain_retirements(c,&failed);if(err&&(failed||op==0x110||op==0x123))return err;}
    if(!c || !c->socket || body->err)return body->err?body->err:-ENOTCONN;
    if(!cb && !fire)return -EINVAL;
    if(zero(id.bytes,16)) {err=stqr_request_id(&id);if(err)return err;}
    if(async_find(c,id.bytes))return -EBUSY;
    err=unknown_admission(c,op,id,body,mutation);if(err){c->status=0;return err;}
    p=sq_alloc(sizeof(*p));if(!p)return -ENOMEM;
    p->sent_capabilities=c->capabilities;
    p->id=id;p->object=object;p->op=op;p->mutation=mutation;p->fire=fire;
    p->offset=off;p->length=len;p->complete=cb;p->arg=arg;p->scope=scope;
    p->sequence=++c->async_sequence;p->cut=p->sequence-1;
    if(cb==async_sync_done)p->retry_deadline=((struct async_sync_group *)arg)->deadline;
    if(op==0x110 || op==0x123)p->retry_deadline=sq_now_ms()+c->timeout;
    if(op==0x122)p->mark=c->pending_mark;
    if(op==0x119){
        struct buf mark=*body;mark.pos=16;
        err=decode_mark(&mark,&p->mark);if(err){async_free(p);return err;}
    }
    /* All submitters build an owned request and drop it after submission.
     * Move it into the ticket for redirects and uncertain mutation recovery.
     * User buffers have already been copied into this private allocation. */
    p->body=*body;
    memset(body,0,sizeof(*body));
    p->memory_cost=sizeof(*p)+p->body.cap;
    if(p->mutation)c->mutation_bytes+=p->memory_cost;
    h=async_hash(id.bytes);p->next=c->async[h];c->async[h]=p;c->async_count++;
    err=async_send(c,p);
    if(err){async_remove(c,p);if(p->channel && (p->transport_failed || err==-EINPROGRESS || err==-EPIPE || err==-ECONNRESET || err==-ENOTCONN || err==-ETIMEDOUT)){broken_error(c,err);}async_free(p);}
    return err;
}
static int async_submit(stqr_client *c,unsigned op,struct buf *body,stqr_id id,
                        stqr_object_id object,int mutation,int fire,
                        stqr_u64 off,stqr_u64 len,stqr_completion cb,void *arg) {
    return async_submit_scoped(c,op,body,id,object,mutation,fire,off,len,cb,arg,NULL);
}
static int async_headers(stqr_client *c,struct sq_async *p,struct buf *m,int *status) {
    struct buf headers={0};const stqr_u8 *raw;size_t n;stqr_u64 count,tags[64];unsigned i,j;
    *status=(int)readvar(m);raw=readblob(m,&n);headers.p=(stqr_u8 *)raw;headers.n=n;
    const stqr_u8 *next=NULL;
    c->query_valid=p->body.n>=80;c->redirect[0]=0;
    if(c->query_valid)memcpy(c->query.bytes,p->body.p+16,32);
    count=readvar(&headers);if(count>64)headers.err=-EPROTO;
    for(i=0;i<count&&!headers.err;i++) {
        tags[i]=readvar(&headers);for(j=0;j<i;j++)if(tags[j]==tags[i])headers.err=-EPROTO;
        raw=readblob(&headers,&n);
        if(tags[i]==50 && p->body.lookup && !headers.err){
            if(n!=50)return -EPROTO;
            next=raw;
        }
        if(tags[i]==2 && (*status==301||*status==302) && !headers.err)headers.err=redirect_patch(c,raw,n,*status,p->op,NULL);
        if((tags[i]==48||tags[i]==49) && !headers.err){struct buf mark={.p=(stqr_u8 *)raw,.n=n};headers.err=tags[i]==48?observe_mark(c,&mark):confirm_mark(c,&mark);mark.pos=0;if(!headers.err)headers.err=decode_mark(&mark,&p->receipt_mark);}
    }
    if(m->err||done(&headers)||*status<100||*status>599)return -EPROTO;
    if(p->body.lookup && *status<300)
        return redirect_patch(c,m->p+m->pos,m->n-m->pos,200,p->op,next);
    return 0;
}
static int async_decode_get(stqr_client *c,struct sq_async *p,struct buf *r,void **data,size_t *actual,stqr_info *info) {
    const stqr_u8 *in;size_t n;stqr_u64 total,range=0;unsigned mode;int err;
    info_decode(r,info);
    if(p->op==0x101) {
        if(readnum(r,8)!=p->offset)r->err=-EPROTO;
        range=readnum(r,8);
        if(readnum(r,8)!=info->length||range>p->length||p->offset>info->length||range>info->length-p->offset)r->err=-EPROTO;
    } else if((p->op==0x110||p->op==0x123)&&p->ranged) {
        if(p->offset>info->length)return -EPROTO;
        range=p->length<info->length-p->offset?p->length:info->length-p->offset;
    }
    mode=(unsigned)readnum(r,1);total=readnum(r,8);in=readblob(r,&n);
    if(done(r)||(mode!=0&&mode!=2)||total!=((p->op==0x101||((p->op==0x110||p->op==0x123)&&p->ranged))?range:info->length)||total>STQR_BUFFER_LIMIT)return -EPROTO;
    if(!mode) {
        if(p->stream.started||n!=total)return -EPROTO;
        put(&p->stream.data,in,n);if(p->stream.data.err)return p->stream.data.err;
    } else if(n||!p->stream.ended||total!=p->stream.length)return -EPROTO;
    err=accept_info(c,info);if(err)return err;
    *data=p->stream.data.p;*actual=p->stream.data.n;p->stream.data.p=NULL;return 0;
}
/* A failed checkpoint/protocol response does not certify successful writes.
 * Keep their tickets until a later successful cut or an uncertain disconnect;
 * definite per-write failures may retire without replacing the fence error. */
static void async_retire_fire(stqr_client *c,struct sq_async *fence,int confirmed,int *error,int *status) {
    unsigned i;int original_error=*error;stqr_u64 first=~(stqr_u64)0;
    for(i=0;i<64;i++) {
        struct sq_async *p=c->async[i],*next;
        while(p){next=p->next;
            if(p->fire&&p->channel==fence->channel&&p->sequence<=fence->cut&&(confirmed||p->error)){
                if(!original_error&&p->error&&p->sequence<first){first=p->sequence;*error=p->error;*status=p->status;}
                async_remove(c,p);async_free(p);
            }
            p=next;
        }
    }
}
void stqr_object_page_free(stqr_object_page *page) {
    if(page){sq_free(page->entries);memset(page,0,sizeof(*page));}
}
static int async_decode_page(stqr_client *c,struct sq_async *p,struct buf *m) {
    stqr_object_page page={0};stqr_object_id previous={{0}};int have=!!p->offset;
    if(have)memcpy(previous.bytes,p->body.p+81,32);
    stqr_u64 count=readnum(m,4);
    if(m->err||count>p->length)return -EPROTO;
    if(count){page.entries=sq_alloc((size_t)count*sizeof(*page.entries));if(!page.entries)return -ENOMEM;}
    for(size_t i=0;i<(size_t)count;i++){
        const stqr_u8 *id=take(m,32);if(!id){stqr_object_page_free(&page);return -EPROTO;}
        memcpy(page.entries[i].id.bytes,id,32);page.entries[i].length=readnum(m,8);
        if(m->err||(have&&memcmp(previous.bytes,id,32)>=0)){stqr_object_page_free(&page);return -EPROTO;}
        previous=page.entries[i].id;have=1;page.count++;
    }
    page.more=(int)readnum(m,1);if(page.more>1)m->err=-EPROTO;
    if(page.more){const stqr_u8 *id=take(m,32);if(!id)m->err=-EPROTO;else {memcpy(page.next.bytes,id,32);if((p->offset&&memcmp(id,p->body.p+81,32)<=0)||(have&&memcmp(id,previous.bytes,32)<0))m->err=-EPROTO;}}
    int err=done(m);
    if(!err&&c->encrypted){
        for(size_t i=0;i<page.count;i++){
            stqr_u8 clear[32];stqr_u64 length;
            err=sq_crypt_id(&c->crypto,page.entries[i].id.bytes,clear,1);
            if(!err)err=sq_plain_length(page.entries[i].length,&length);
            if(err)break;
            memcpy(page.entries[i].id.bytes,clear,32);page.entries[i].length=length;
        }
        if(!err&&page.more){stqr_u8 clear[32];
            err=sq_crypt_id(&c->crypto,page.next.bytes,clear,1);
            if(!err)memcpy(page.next.bytes,clear,32);
        }
    }
    if(err){stqr_object_page_free(&page);return err;}*p->page=page;return 0;
}
static int async_decode_access(stqr_client *c,struct sq_async *p,struct buf *m) {
    const stqr_u8 *id=take(m,16);if(!id||memcmp(id,c->bucket.bytes,16))return -EPROTO;
    readnum(m,8);size_t ignored;readblob(m,&ignored);unsigned state=(unsigned)readnum(m,1);
    for(unsigned i=0;i<3;i++)readnum(m,1);
    for(unsigned i=0;i<3;i++)readnum(m,2);
    boolean(m);readnum(m,2);readnum(m,8);readnum(m,1);readnum(m,8);
    boolean(m);readnum(m,8);readnum(m,4);stqr_u32 permissions=(stqr_u32)readnum(m,4);
    if(c->capabilities&STQR_CAP_ENCRYPTED_BUCKETS){
        int encrypted=boolean(m);size_t ignored;readblob(m,&ignored);readblob(m,&ignored);
        if(encrypted!=c->encrypted)m->err=-EPROTO;
    }
    int err=done(m);if(err||state>2||(permissions&~15U)||(state&&(permissions&~1U)))return -EPROTO;
    *p->permissions=permissions;return 0;
}
/* Retry only the barrier's own backpressure. A deferred mutation error
 * precedes its fence response and must still reach the caller unchanged. */
static int async_fence_write_failed(stqr_client *c,const struct sq_async *fence) {
    for(unsigned i=0;i<64;i++)for(struct sq_async *p=c->async[i];p;p=p->next)
        if(p->fire&&p->channel==fence->channel&&p->sequence<=fence->cut&&p->error)return 1;
    return 0;
}
/* A partial frame has its own byte-progress deadline. Until the frame
 * completes we cannot attribute it to a particular in-flight request. */
static stqr_u64 async_next_wake(stqr_client *c) {
    struct sq_receive *r=receive_state(c);
    stqr_u64 due=r->started && c->timeout ? r->progressed+c->timeout : 0;
    for(unsigned i=0;i<64;i++)for(struct sq_async *p=c->async[i];p;p=p->next) {
        if(p->channel!=c->active)continue;
        if(p->retry_at && (!due || p->retry_at<due))due=p->retry_at;
        if(!r->started && p->reply_deadline && (!due || p->reply_deadline<due))
            due=p->reply_deadline;
    }
    return due;
}
static void async_arm_deadline(stqr_client *c) {
    if(!c || !c->socket)return;
    stqr_u64 due=async_next_wake(c),now=sq_now_ms();
    sq_receive_deadline(c->socket,!due?0:due>now?(unsigned)(due-now):1);
}
static int async_retry_progress(stqr_client *c) {
    stqr_u64 now=sq_now_ms();
    for(unsigned i=0;i<64;i++)for(struct sq_async *p=c->async[i];p;p=p->next) {
        if(p->channel!=c->active||!p->retry_at||p->retry_at>now)continue;
        p->retry_at=0;
        if(p->retry_deadline&&now>=p->retry_deadline) {
            async_finish(c,p,-ETIMEDOUT,503,NULL,0,NULL);
            async_arm_deadline(c);return 1;
        }
        int err=async_send(c,p);
        if(err) {
            if(p->transport_failed||err==-EPIPE||err==-ECONNRESET||err==-ENOTCONN||err==-ETIMEDOUT) {
                broken_error(c,err);return err;
            }
            async_finish(c,p,err,0,NULL,0,NULL);
        }
        async_arm_deadline(c);return 1;
    }
    return 0;
}
static int async_dispatch(stqr_client *c,unsigned kind,unsigned op,const stqr_u8 *id,struct buf *m) {
    struct sq_async *p;int err,status=0;stqr_info info={0};void *data=NULL;size_t n=0;
    if(kind==4) {
        const stqr_u8 *parent=take(m,16);
        if(!parent)return -EPROTO;
        p=async_find(c,parent);
        if(!p)return 0;
        if(op!=p->wire_op)return -EPROTO;
        err=receive_body(&p->stream,m);
        if(!err)async_expect_reply(c,p);
        return err?err:1;
    }
    if(kind!=2 || !(p=async_find(c,id)))return 0;
    if(op!=p->wire_op)return -EPROTO;
    if(p->reply_deadline) {
        p->reply_deadline=0;
        async_arm_deadline(c);
    }
    err=async_headers(c,p,m,&status);if(err)return err;
    c->status=status;
    int lookup=p->body.lookup;
    /* Failure to locate an owner cannot establish object absence. */
    if(lookup && status==404)c->status=status=503;
    if(status==301)p->temporary=0;
    if(status==302 && ++p->temporary>(p->mutation?1U:2U))err=-ELOOP;
    else if(c->redirect[0] && (lookup || ++p->redirects<=16)) {
        char endpoint[512];stqr_u64 revision=c->redirect_revision,epoch=c->redirect_epoch;stqr_id runtime=c->redirect_runtime;
        memcpy(endpoint,c->redirect,sizeof(endpoint));
        err=select_endpoint(c,endpoint);
        if(err==-ENOTCONN && c->nonblocking_owners && !p->fire)p->channel=c->active;
        if(!err && p->body.n>=80) {
            unsigned k;for(k=0;k<8;k++){p->body.p[48+k]=(stqr_u8)(revision>>(8*k));p->body.p[56+k]=(stqr_u8)(epoch>>(8*k));}
            memcpy(p->body.p+64,runtime.bytes,16);drop(&p->stream.data);memset(&p->stream,0,sizeof(p->stream));
            p->body.lookup=0;
            err=async_send(c,p);
        }
        if(!err){
            if(lookup && p->fire)async_sync_progress(c);
            return 1;
        }
        if(lookup)c->status=status=0;
    } else err=status>=300?status_errno(status):0;
    if(p->fire){
        p->error=err;p->status=status;
        if(lookup){p->body.lookup=0;async_sync_progress(c);}
        return 1;
    }
    if(status==503&&c->timeout&&(p->op==0x110 || p->op==0x123 || p->op==0x119||
       (p->op==0x122&&!async_fence_write_failed(c,p)))) {
        stqr_u64 now=sq_now_ms();
        if(!p->retry_deadline||now<p->retry_deadline) {
            stqr_u64 delay=50;
            if(p->retry_deadline&&p->retry_deadline-now<delay)delay=p->retry_deadline-now;
            p->retry_at=now+delay;async_arm_deadline(c);return 1;
        }
        err=-ETIMEDOUT;
    }
    if(!err&&(p->op==0x110||p->op==0x123)) {
        const stqr_u8 *sid=take(m,16);stqr_u64 cursor=readnum(m,8);
        if(!sid||memcmp(sid,p->subscription.bytes,16)||!cursor)err=-EPROTO;
        if(!err)err=async_decode_get(c,p,m,&data,&n,&info);
        if(!err&&p->op==0x123) {
            struct sq_binding *binding=*binding_slot(c,p->subscription);
            if(!binding||!binding->invalidate||binding->invalidated)err=-ESTALE;
            else {binding->pending=0;binding->channel=p->channel;binding->scope_session=p->sent_session;*p->cursor=cursor;}
        } else if(!err) {
            struct sq_binding *binding=sq_alloc(sizeof(*binding));
            if(!binding)err=-ENOMEM;
            else {binding->id=p->subscription;binding->channel=p->channel;binding->scope_session=p->sent_session;binding->next=c->bindings[binding_bucket(binding->id)];c->bindings[binding_bucket(binding->id)]=binding;*p->cursor=cursor;}
        }
    }
    else if(!err&&(p->op==0x100||p->op==0x101))err=async_decode_get(c,p,m,&data,&n,&info);
    else if(!err&&(p->op==0x107||p->op==0x108||p->op==0x102||p->op==0x103||p->op==0x104||p->op==0x105)){
        info_decode(m,&info);
        if(p->op==0x103 && (readnum(m,8)!=p->offset || readnum(m,8)!=p->length || readnum(m,8)!=info.length))m->err=-EPROTO;
        stqr_u64 start=0;if(p->op==0x104){start=readnum(m,8);if(start>info.length||p->length!=info.length-start)m->err=-EPROTO;}
        err=done(m);if(!err)err=accept_info(c,&info);if(!err&&p->append_start)*p->append_start=start;
    }
    else if(!err&&p->op==0x117)err=async_decode_page(c,p,m);
    else if(!err&&p->op==0x10c)err=async_decode_access(c,p,m);
    else if(!err&&p->op==0x106)err=done(m);
    else if(!err&&p->op==0x11b)err=decode_space(m,p->space);
    else if(!err&&p->op==0x111){
        struct sq_binding **at=binding_slot(c,p->subscription);err=done(m);
        if(!err&&*at)unlink_binding(c,at);
    }
    else if(!err&&p->op==0x119){
        stqr_commit_mark durable;
        err=decode_mark(m,&durable);
        if(!err && (memcmp(durable.boot.bytes,p->mark.boot.bytes,16) || durable.sequence<p->mark.sequence))err=-EPROTO;
        if(!err){note_active(c,&durable);unknown_confirm(c,p->channel,&durable);}
    }
    else if(p->op==0x122){
        stqr_id boot={{0}};
        if(!err){
            const stqr_u8 *raw=take(m,16);readnum(m,8);
            if(done(m)||!raw||zero(raw,16))err=-EPROTO;
            else memcpy(boot.bytes,raw,16);
            /* A different incarnation cannot certify the captured prefix, but
             * this is known ACK state, not an unknown mutation. Keep it for
             * explicit boot-qualified proof instead of poisoning the client. */
            if(!err&&p->mark.sequence&&memcmp(p->mark.boot.bytes,boot.bytes,16))err=-ESTALE;
        }
        if(!err){
            stqr_commit_mark covered=p->channel->submitted==p->sequence?c->pending_mark:p->mark;
            if(covered.sequence&&!memcmp(covered.boot.bytes,boot.bytes,16)){
                /* ConnectionSync covers this socket only. It must not retire
                 * a different socket's old prefix, even from the same boot. */
                if(!memcmp(c->pending_mark.boot.bytes,covered.boot.bytes,16)&&c->pending_mark.sequence<=covered.sequence)
                    memset(&c->pending_mark,0,sizeof(c->pending_mark));
                if(!prefix_contains(c->detached_mark,c->detached_extra,covered.boot.bytes))note_active(c,&covered);
            }
        }
        if(!err&&(c->capabilities&STQR_CAP_RESTART_RECONCILIATION)&&memcmp(boot.bytes,c->write_epoch.bytes,16))err=-EPROTO;
        if(!err)unknown_cover(c,p->channel,p->cut,p->sent_session);
        async_retire_fire(c,p,!err,&err,&status);
    }
    if(p->op==0x123&&err){struct sq_binding **at=binding_slot(c,p->subscription);if(*at&&(*at)->pending&&(*at)->invalidate)unlink_binding(c,at);sq_free(data);data=NULL;n=0;}
    if(!err&&p->mutation)unknown_note_success(c,p);
    async_finish(c,p,err,status,data,n,(p->op==0x100||p->op==0x101||p->op==0x107||p->op==0x108||p->op==0x110||p->op==0x123||p->op==0x102||p->op==0x103||p->op==0x104||p->op==0x105)?&info:NULL);
    return 1;
}
int stqr_delete_async(stqr_client *c,stqr_object_id id,const stqr_options *o,stqr_completion cb,void *arg) {
    struct buf b={0};int err;if(!c||!o||!cb)return -EINVAL;
    if(c->encrypted&&(o->has_compare||o->has_length||!c->encryption_ready))return -EOPNOTSUPP;
    int was_internal=c->crypto_internal;
    if(c->encrypted)c->crypto_internal=1;
    reference(c,&b,id);err=options(&b,o);
    if(!err)err=async_submit(c,0x106,&b,o->request_id,id,1+!!o->accepted,0,0,0,cb,arg);
    drop(&b);c->crypto_internal=was_internal;return err;
}
int stqr_unsubscribe_async(stqr_client *c,stqr_id sid,stqr_completion cb,void *arg) {
    struct buf b={0};stqr_id rid;struct sq_async *p;int err;
    if(!c||!cb||zero(sid.bytes,16))return -EINVAL;
    {struct sq_binding *binding=*binding_slot(c,sid);
        if(binding){save_channel(c);load_channel(c,binding->channel);}}
    err=stqr_request_id(&rid);if(err)return err;
    put(&b,sid.bytes,16);err=async_submit(c,0x111,&b,rid,(stqr_object_id){{0}},0,0,0,0,cb,arg);drop(&b);
    if(!err){p=async_find(c,rid.bytes);p->subscription=sid;}
    return err;
}
struct sq_encrypted_read {
    stqr_client *client;
    stqr_object_id id;
    stqr_u64 offset,length;
    int ranged,metadata_only;
    stqr_completion complete;
    void *arg;
};
static void encrypted_read_done(void *,int,int,void *,size_t,const stqr_info *);
int stqr_subscribe_async(stqr_client *c,stqr_object_id id,stqr_id sid,stqr_u64 *cursor,stqr_completion cb,void *arg) {
    struct buf b={0};stqr_id rid;struct sq_async *p;int err;
    if(!c||!cursor||!cb||zero(sid.bytes,16))return -EINVAL;
    if(c->encrypted&&!c->crypto_internal){
        struct sq_encrypted_read *job=sq_alloc(sizeof(*job));if(!job)return -ENOMEM;
        job->client=c;job->id=id;job->offset=0;job->length=0;
        job->ranged=0;job->metadata_only=0;job->complete=cb;job->arg=arg;
        c->crypto_internal=1;
        err=stqr_subscribe_async(c,id,sid,cursor,encrypted_read_done,job);
        c->crypto_internal=0;
        if(err)sq_free(job);
        return err;
    }
    if(!(c->capabilities&STQR_CAP_SUBSCRIPTIONS))return -EOPNOTSUPP;
    if(*binding_slot(c,sid))return -EBUSY;
    err=stqr_request_id(&rid);if(err)return err;
    reference(c,&b,id);put(&b,sid.bytes,16);number(&b,0,1);
    number(&b,0,8);number(&b,0,8);number(&b,0,1);
    err=async_submit(c,0x110,&b,rid,id,0,0,0,0,cb,arg);drop(&b);
    if(!err){p=async_find(c,rid.bytes);p->subscription=sid;p->cursor=cursor;}
    return err;
}
int stqr_invalidate_async(stqr_client *c,stqr_object_id id,stqr_id sid,int ranged,
                          stqr_u64 offset,stqr_u64 length,const stqr_u64 *resume,
                          stqr_u64 *cursor,stqr_completion cb,void *arg) {
    struct buf b={0};stqr_id rid;struct sq_async *p;struct sq_binding *binding;int err;
    if(!c||!cursor||!cb||zero(sid.bytes,16)||length>~(stqr_u64)0-offset)return -EINVAL;
    if(c->encrypted&&!c->crypto_internal){
        struct sq_encrypted_read *job=sq_alloc(sizeof(*job));if(!job)return -ENOMEM;
        job->client=c;job->id=id;job->offset=offset;job->length=length;
        job->ranged=!!ranged;job->metadata_only=0;job->complete=cb;job->arg=arg;
        c->crypto_internal=1;
        err=stqr_invalidate_async(c,id,sid,0,0,0,resume,cursor,encrypted_read_done,job);
        c->crypto_internal=0;
        if(err)sq_free(job);
        return err;
    }
    if(!(c->capabilities&STQR_CAP_SUBSCRIPTIONS))return -EOPNOTSUPP;
    if(*binding_slot(c,sid))return -EBUSY;
    binding=sq_alloc(sizeof(*binding));if(!binding)return -ENOMEM;
    err=stqr_request_id(&rid);if(err){sq_free(binding);return err;}
    reference(c,&b,id);put(&b,sid.bytes,16);number(&b,!!ranged,1);
    number(&b,offset,8);number(&b,length,8);number(&b,!!resume,1);
    if(resume)number(&b,*resume,8);
    err=async_submit(c,0x123,&b,rid,id,0,0,offset,length,cb,arg);drop(&b);
    if(err){sq_free(binding);return err;}
    p=async_find(c,rid.bytes);p->subscription=sid;p->cursor=cursor;p->ranged=!!ranged;
    binding->id=sid;binding->channel=p->channel;binding->scope_session=p->sent_session;
    binding->invalidate=1;binding->pending=1;
    {unsigned slot=binding_bucket(sid);binding->next=c->bindings[slot];c->bindings[slot]=binding;}
    return 0;
}
static void encrypted_read_done(void *opaque,int error,int status,void *data,size_t length,const stqr_info *wire_info) {
    struct sq_encrypted_read *job=opaque;
    stqr_info info;
    stqr_u8 *plain=NULL;size_t plain_length=0;
    if(!error){
        if(!wire_info)error=-EPROTO;
        else error=sq_decrypt_value(&job->client->crypto,job->id.bytes,
                                    data,length,&plain,&plain_length);
    }
    if(!error && !job->ranged && !job->metadata_only && length==wire_info->length)
        remember_wire(job->client,job->id,data,length);
    else sq_free(data);
    if(!error){
        info=*wire_info;info.length=plain_length;
        if(job->metadata_only){sq_secret_free(plain,plain_length);plain=NULL;plain_length=0;}
        else if(job->ranged){
            size_t start=job->offset<plain_length?(size_t)job->offset:plain_length;
            size_t n=plain_length-start;
            if(n>job->length)n=(size_t)job->length;
            stqr_u8 *part=sq_alloc(n);
            if(!part)error=-ENOMEM;
            else {if(n)memcpy(part,plain+start,n);}
            sq_secret_free(plain,plain_length);plain=part;plain_length=n;
        }
    }
    job->complete(job->arg,error,status,error?NULL:plain,error?0:plain_length,
                  error?NULL:&info);
    if(error)sq_secret_free(plain,plain_length);
    sq_free(job);
}
static int encrypted_read_async(stqr_client *c,stqr_object_id id,int metadata_only,stqr_completion cb,void *arg) {
    struct sq_encrypted_read *job=sq_alloc(sizeof(*job));int err;
    if(!job)return -ENOMEM;
    job->client=c;job->id=id;
    job->ranged=0;job->metadata_only=metadata_only;job->complete=cb;job->arg=arg;
    c->crypto_internal=1;
    err=stqr_get_async(c,id,encrypted_read_done,job);
    c->crypto_internal=0;
    if(err)sq_free(job);
    return err;
}
int stqr_get_async(stqr_client *c,stqr_object_id id,stqr_completion cb,void *arg) {
    struct buf b={0};stqr_id rid={{0}};int err;if(!c)return -EINVAL;
    if(c->encrypted&&!c->crypto_internal){if(!cb)return -EINVAL;
        return encrypted_read_async(c,id,0,cb,arg);}
    reference_mode(c,&b,id,1,1);number(&b,0,1);err=async_submit(c,0x100,&b,rid,id,0,0,0,0,cb,arg);drop(&b);return err;
}
struct sq_range_read {
    stqr_client *client;
    stqr_object_id id;
    stqr_u64 off, len;
    struct sq_read_window window;
    stqr_completion complete;
    void *arg;
};

static int submit_range_read(struct sq_range_read *job);

static void range_read_done(void *opaque, int error, int status, void *wire,
                            size_t n, const stqr_info *wire_info)
{
    struct sq_range_read *job = opaque;
    stqr_info info;
    void *data = NULL;
    size_t actual = 0;
    if (error == -EINVAL && status == 400 && job->window.start) {
        sq_free(wire);
        /* Probe once for the length when the raw offset was past EOF. */
        job->window = sq_plan_range(0,0);
        error = submit_range_read(job);
        if (!error) return;
        status = 0;
    } else {
        if (!error && !wire_info) error = -EPROTO;
        if (!error) {
            info = *wire_info;
            error = sq_open_window(&job->client->crypto,job->id.bytes,job->window,
                                   job->off,job->len,wire,n,&info,&data,&actual);
        }
        sq_free(wire);
    }
    job->complete(job->arg,error,status,data,actual,error ? NULL : &info);
    sq_free(job);
}

static int submit_range_read(struct sq_range_read *job)
{
    stqr_client *c = job->client;
    int saved = c->crypto_internal, err;
    c->crypto_internal = 1;
    err = stqr_get_range_async(c,job->id,job->window.start,job->window.size,
                               range_read_done,job);
    c->crypto_internal = saved;
    return err;
}

int stqr_get_range_async(stqr_client *c, stqr_object_id id, stqr_u64 off,
                         stqr_u64 len, stqr_completion cb, void *arg)
{
    struct buf b = {0};
    stqr_id rid = {{0}};
    int err;
    if (!c || len > ~(stqr_u64)0 - off) return -EINVAL;
    if (c->encrypted && !c->crypto_internal) {
        struct sq_range_read *job;
        if (!cb) return -EINVAL;
        job = sq_alloc(sizeof(*job));
        if (!job) return -ENOMEM;
        *job = (struct sq_range_read){c,id,off,len,sq_plan_range(off,len),cb,arg};
        err = submit_range_read(job);
        if (err) sq_free(job);
        return err;
    }
    reference_mode(c,&b,id,1,1);
    number(&b,off,8);
    number(&b,len,8);
    number(&b,0,1);
    err = async_submit(c,0x101,&b,rid,id,0,0,off,len,cb,arg);
    drop(&b);
    return err;
}
int stqr_bucket_space_async(stqr_client *c,stqr_space *space,stqr_completion cb,void *arg) {
    struct buf body={0};stqr_id rid;int err;
    if(!c || !space || !cb)return -EINVAL;
    err=stqr_request_id(&rid);if(err)return err;
    put(&body,c->bucket.bytes,16);
    err=async_submit(c,0x11b,&body,rid,(stqr_object_id){{0}},0,0,0,0,cb,arg);drop(&body);
    if(!err)async_find(c,rid.bytes)->space=space;
    return err;
}
int stqr_stat_async(stqr_client *c,stqr_object_id id,stqr_completion cb,void *arg) {
    struct buf b={0};stqr_id rid={{0}};int err;if(!c)return -EINVAL;reference_mode(c,&b,id,1,1);
    if(c->encrypted&&!c->crypto_internal){drop(&b);if(!cb)return -EINVAL;
        return encrypted_read_async(c,id,1,cb,arg);}
    err=async_submit(c,0x107,&b,rid,id,0,0,0,0,cb,arg);drop(&b);return err;
}
struct sq_encrypted_cas {
    stqr_client *client;stqr_object_id id;stqr_options options;
    stqr_transport_scope *scope;stqr_completion complete;void *arg;
    unsigned whole,retries;stqr_u64 offset;size_t expected_n,replacement_n,result_n;
    stqr_u8 values[];
};
static void encrypted_cas_read(void *,int,int,void *,size_t,const stqr_info *);
static void encrypted_cas_complete(struct sq_encrypted_cas *job,int error,int status,const stqr_info *wire_info){
    stqr_info info;
    if(wire_info){info=*wire_info;info.length=job->result_n;}
    job->complete(job->arg,error,status,NULL,0,wire_info?&info:NULL);
    sq_secret_free(job,sizeof(*job)+job->expected_n+job->replacement_n);
}
static void encrypted_cas_written(void *opaque,int error,int status,void *data,size_t n,const stqr_info *info){
    struct sq_encrypted_cas *job=opaque;(void)n;sq_free(data);
    if(error==-EAGAIN&&status==412&&job->retries<8){
        job->retries++;
        int err=stqr_request_id(&job->options.request_id);
        if(!err){job->client->crypto_internal=1;
            err=stqr_get_async(job->client,job->id,encrypted_cas_read,job);
            job->client->crypto_internal=0;
            if(!err)return;
        }
        error=err;status=0;
    }
    if(!error && info && !job->whole){
        stqr_u64 actual;
        error=sq_plain_length(info->length,&actual);
        if(!error)job->result_n=actual;
    }
    encrypted_cas_complete(job,error,status,info);
}
static int encrypted_cas_apply(void *opaque,int error,int status,void *data,size_t wire_n,
                               const stqr_info *wire_info,stqr_u8 *plain,size_t plain_n){
    int immediate=plain!=NULL;
    struct sq_encrypted_cas *job=opaque;stqr_client *c=job->client;
    stqr_u8 *next_wire=NULL,*patch=NULL;
    size_t next_wire_n=0,patch_n=0,wire_off=0;
    const stqr_u8 *expected=job->values,*replacement=job->values+job->expected_n;
    if(error==-ENOENT && job->whole && job->options.absent){error=0;data=NULL;wire_n=0;}
    else if(error)goto fail;
    else if(!immediate && !wire_info){error=-EPROTO;goto fail;}
    if(data && !immediate){error=sq_decrypt_value(&c->crypto,job->id.bytes,data,wire_n,&plain,&plain_n);if(error)goto fail;}
    if(job->whole){
        if((job->options.absent&&data)||(!job->options.absent&&
           (plain_n!=job->expected_n || (plain_n&&memcmp(plain,expected,plain_n))))){error=-EAGAIN;status=412;goto fail;}
        job->result_n=job->replacement_n;
        error=sq_encrypt_value(&c->crypto,job->id.bytes,replacement,job->replacement_n,&next_wire,&next_wire_n);
        if(error)goto fail;
        if(wire_n>2U*SQ_CHUNK||next_wire_n>2U*SQ_CHUNK){error=-E2BIG;goto fail;}
        c->crypto_internal=1;
        error=job->scope?stqr_cas_scoped_async(c,job->id,1,0,data,wire_n,next_wire,next_wire_n,&job->options,job->scope,encrypted_cas_written,job):
              stqr_cas_async(c,job->id,1,0,data,wire_n,next_wire,next_wire_n,&job->options,encrypted_cas_written,job);
        c->crypto_internal=0;
    }else{
        if(!data||job->offset>plain_n||job->expected_n>plain_n-job->offset||
           (job->expected_n&&memcmp(plain+(size_t)job->offset,expected,job->expected_n))){error=-EAGAIN;status=412;goto fail;}
        job->result_n=plain_n;
        if(!job->expected_n){
            stqr_info info=*wire_info;info.length=plain_n;
            sq_free(data);if(plain)sq_secret_free(plain,plain_n);
            encrypted_cas_complete(job,0,200,&info);return 0;
        }
        size_t first=(size_t)(job->offset/SQ_PLAIN_BLOCK);
        size_t last=(size_t)((job->offset+job->expected_n-1)/SQ_PLAIN_BLOCK);
        wire_off=first*SQ_CIPHER_BLOCK;
        size_t end=(last+1)*SQ_CIPHER_BLOCK;if(end>wire_n)end=wire_n;
        patch_n=end-wire_off;patch=sq_alloc(patch_n);
        if(!patch){error=-ENOMEM;goto fail;}
        memcpy(plain+(size_t)job->offset,replacement,job->replacement_n);
        size_t at=0;
        for(size_t block=first;block<=last;block++){
            size_t block_n=plain_n-block*SQ_PLAIN_BLOCK;if(block_n>SQ_PLAIN_BLOCK)block_n=SQ_PLAIN_BLOCK;
            error=sq_frame_crypt(&c->crypto,job->id.bytes,block,plain+block*SQ_PLAIN_BLOCK,
                                 block_n,patch+at,0);
            if(error)goto fail;
            at+=block_n+SQ_FRAME_OVERHEAD;
        }
        if(at!=patch_n){error=-EBADMSG;goto fail;}
        c->crypto_internal=1;
        error=job->scope?stqr_cas_scoped_async(c,job->id,0,wire_off,(stqr_u8 *)data+wire_off,patch_n,patch,patch_n,&job->options,job->scope,encrypted_cas_written,job):
              stqr_cas_async(c,job->id,0,wire_off,(stqr_u8 *)data+wire_off,patch_n,patch,patch_n,&job->options,encrypted_cas_written,job);
        c->crypto_internal=0;
    }
    if(error)goto fail;
    if(plain)sq_secret_free(plain,plain_n);
    if(next_wire)sq_secret_free(next_wire,next_wire_n);
    if(patch)sq_secret_free(patch,patch_n);
    sq_free(data);
    return 0;
fail:
    if(plain)sq_secret_free(plain,plain_n);
    if(next_wire)sq_secret_free(next_wire,next_wire_n);
    if(patch)sq_secret_free(patch,patch_n);
    sq_free(data);
    if(immediate)return error;
    encrypted_cas_complete(job,error,status,NULL);
    return 0;
}
static void encrypted_cas_read(void *opaque,int error,int status,void *data,size_t n,const stqr_info *info){
    encrypted_cas_apply(opaque,error,status,data,n,info,NULL,0);
}
static int encrypted_cas_async(stqr_client *c,stqr_object_id id,unsigned whole,stqr_u64 off,
                               const void *expected,size_t en,const void *replacement,size_t rn,
                               const stqr_options *o,stqr_transport_scope *scope,stqr_completion cb,void *arg){
    if(!c->encryption_ready||o->has_compare||o->has_length||en>SIZE_MAX-sizeof(struct sq_encrypted_cas)-rn)return -EOPNOTSUPP;
    struct sq_encrypted_cas *job=sq_alloc(sizeof(*job)+en+rn);if(!job)return -ENOMEM;
    memset(job,0,sizeof(*job));job->client=c;job->id=id;job->options=*o;
    job->scope=scope;job->complete=cb;job->arg=arg;job->whole=whole;job->offset=off;
    job->expected_n=en;job->replacement_n=rn;
    if(en)memcpy(job->values,expected,en);
    if(rn)memcpy(job->values+en,replacement,rn);
    void *wire=NULL;
    stqr_u8 *plain=NULL;
    size_t wire_n=0,plain_n=0;
    int err;
    if(!o->absent && take_wire(c,id,whole,off,expected,en,&wire,&wire_n,&plain,&plain_n)){
        err=encrypted_cas_apply(job,0,0,wire,wire_n,NULL,plain,plain_n);
    }else{
        c->crypto_internal=1;
        err=stqr_get_async(c,id,encrypted_cas_read,job);
        c->crypto_internal=0;
    }
    if(err)sq_secret_free(job,sizeof(*job)+en+rn);
    return err;
}
static int async_cas(stqr_client *c,stqr_object_id id,unsigned scope,stqr_u64 off,const void *expected,size_t en,const void *replacement,size_t rn,const stqr_options *o,stqr_transport_scope *completed,stqr_completion cb,void *arg) {
    struct buf b={0};int err;
    if(!c||!o||!cb||scope>1||en>(c->encrypted&&c->crypto_internal?2U*SQ_CHUNK:SQ_CHUNK)||rn>(c->encrypted&&c->crypto_internal?2U*SQ_CHUNK:SQ_CHUNK)||(en&&!expected)||(rn&&!replacement)||(scope==0&&en!=rn)||(scope==1&&off)||rn>~(stqr_u64)0-off)return -EINVAL;
    if(c->encrypted&&!c->crypto_internal)return encrypted_cas_async(c,id,scope,off,expected,en,replacement,rn,o,completed,cb,arg);
    reference(c,&b,id);number(&b,scope,1);number(&b,off,8);err=options(&b,o);
    if(!err){blob(&b,expected,en);blob(&b,replacement,rn);err=async_submit_scoped(c,0x108,&b,o->request_id,id,1+!!o->accepted,0,off,rn,cb,arg,completed);}
    drop(&b);return err;
}
int stqr_cas_async(stqr_client *c,stqr_object_id id,unsigned scope,stqr_u64 off,const void *expected,size_t en,const void *replacement,size_t rn,const stqr_options *o,stqr_completion cb,void *arg) {
    return async_cas(c,id,scope,off,expected,en,replacement,rn,o,NULL,cb,arg);
}
int stqr_cas_scoped_async(stqr_client *c,stqr_object_id id,unsigned scope,stqr_u64 off,const void *expected,size_t en,const void *replacement,size_t rn,const stqr_options *o,stqr_transport_scope *completed,stqr_completion cb,void *arg) {
    if(!completed)return -EINVAL;
    memset(completed,0,sizeof(*completed));
    if(!o || zero(o->request_id.bytes,16))return -EINVAL;
    return async_cas(c,id,scope,off,expected,en,replacement,rn,o,completed,cb,arg);
}
static int async_put(stqr_client *c,stqr_object_id id,stqr_u64 off,const void *data,size_t n,const stqr_options *o,int ranged,stqr_completion cb,void *arg) {
    struct buf b={0};int err;
    if(!c||!o||n>(c->encrypted&&c->crypto_internal?STQR_BUFFER_LIMIT-512U:SQ_CHUNK)||(n&&!data)||n>~(stqr_u64)0-off)return -EINVAL;
    if(!cb&&!(c->capabilities&STQR_CAP_CONNECTION_SYNC)){stqr_options opt=*o;stqr_info info;opt.accepted=1;return ranged?stqr_put_range(c,id,off,data,n,&opt,&info):stqr_put(c,id,data,n,&opt,&info);}
    reference(c,&b,id);if(ranged)number(&b,off,8);err=options(&b,o);
    if(!err){number(&b,0,1);number(&b,n,8);blob(&b,data,n);err=async_submit(c,ranged?0x103:0x102,&b,o->request_id,id,cb?(1+!!o->accepted):2,!cb,off,n,cb,arg);}
    drop(&b);return err;
}
struct sq_encrypted_write {stqr_completion complete;void *arg;size_t length;};
static int encrypted_put_guarded_async(stqr_client *,stqr_object_id,const void *,size_t,
                                       const stqr_options *,stqr_completion,void *);
static void encrypted_write_done(void *opaque,int error,int status,void *data,size_t length,const stqr_info *wire_info){
    struct sq_encrypted_write *job=opaque;stqr_info info;
    if(wire_info){info=*wire_info;info.length=job->length;}
    job->complete(job->arg,error,status,data,length,wire_info?&info:NULL);
    sq_free(job);
}
static int encrypted_put_async(stqr_client *c,stqr_object_id id,const void *data,size_t n,
                               const stqr_options *o,stqr_completion cb,void *arg){
    stqr_u8 *wire=NULL;size_t wire_length=0;int err;
    struct sq_encrypted_write *job=NULL;
    if(!c->encryption_ready||!o)return -EOPNOTSUPP;
    if(o->has_compare||o->has_length)return encrypted_put_guarded_async(c,id,data,n,o,cb,arg);
    err=sq_encrypt_value(&c->crypto,id.bytes,data,n,&wire,&wire_length);
    if(err)return err;
    if(cb){job=sq_alloc(sizeof(*job));if(!job){sq_secret_free(wire,wire_length);return -ENOMEM;}
        job->complete=cb;job->arg=arg;job->length=n;}
    c->crypto_internal=1;
    err=async_put(c,id,0,wire,wire_length,o,0,cb?encrypted_write_done:NULL,job);
    c->crypto_internal=0;
    sq_secret_free(wire,wire_length);
    if(err)sq_free(job);
    return err;
}
int stqr_put_async(stqr_client *c,stqr_object_id id,const void *p,size_t n,const stqr_options *o){
    if(c&&c->encrypted&&!c->crypto_internal)return encrypted_put_async(c,id,p,n,o,NULL,NULL);
    return async_put(c,id,0,p,n,o,0,NULL,NULL);
}
struct sq_encrypted_range_put {
    stqr_client *client;stqr_object_id id;stqr_options options;
    stqr_id public_request;
    stqr_u64 offset;size_t length,result_length,allocation;int full_put,raw_started;
    unsigned retries;
    stqr_completion complete;void *arg;stqr_u64 *append_start;
    stqr_u8 *final_wire,*guard_frame;size_t final_n,final_off,guard_n;
    stqr_u8 payload[];
};
static void encrypted_range_put_read(void *,int,int,void *,size_t,const stqr_info *);
static void encrypted_range_put_done(void *opaque,int error,int status,void *data,size_t n,const stqr_info *wire_info){
    struct sq_encrypted_range_put *job=opaque;stqr_info info;(void)n;sq_free(data);
    if(error==-EAGAIN&&status==412&&job->raw_started&&job->retries<8){
        job->raw_started=0;job->retries++;
        int err=stqr_request_id(&job->options.request_id);
        if(!err){job->client->crypto_internal=1;
            err=stqr_get_async(job->client,job->id,encrypted_range_put_read,job);
            job->client->crypto_internal=0;
            if(!err)return;
        }
        error=err;status=0;
    }
    if(wire_info){stqr_u64 plain_length=0;info=*wire_info;
        if(!sq_plain_length(info.length,&plain_length))info.length=plain_length;
        else info.length=job->result_length;}
    if(job->append_start&&(!error||!job->raw_started))
        sq_append_attempt_forget(job->client,job->public_request);
    if(!error&&job->append_start)*job->append_start=job->result_length-job->length;
    if(job->complete)job->complete(job->arg,error,status,NULL,0,wire_info?&info:NULL);
    if(job->final_wire)sq_secret_free(job->final_wire,job->final_n);
    if(job->guard_frame)sq_secret_free(job->guard_frame,job->guard_n);
    sq_secret_free(job,job->allocation);
}
static void encrypted_trunc_stage_done(void *opaque,int error,int status,void *data,size_t n,const stqr_info *wire_info){
    struct sq_encrypted_range_put *job=opaque;stqr_client *c=job->client;
    stqr_options opt={0};(void)n;sq_free(data);
    if(error||!job->final_wire){encrypted_range_put_done(job,error,status,NULL,0,wire_info);return;}
    if(stqr_request_id(&opt.request_id)){encrypted_range_put_done(job,-EIO,0,NULL,0,NULL);return;}
    opt.accepted=job->options.accepted;
    opt.has_length=1;opt.length=job->final_off?job->final_off:SQ_CIPHER_BLOCK;
    if(job->guard_frame){opt.has_compare=1;opt.compare_offset=0;
        opt.compare=job->guard_frame;opt.compare_size=job->guard_n;}
    c->crypto_internal=1;
    int err=async_put(c,job->id,job->final_off,job->final_wire,job->final_n,
                      &opt,job->final_off!=0,encrypted_range_put_done,job);
    c->crypto_internal=0;
    if(err)encrypted_range_put_done(job,err,0,NULL,0,NULL);
}
static void encrypted_range_put_read(void *opaque,int error,int status,void *wire,size_t wire_n,const stqr_info *wire_info){
    struct sq_encrypted_range_put *job=opaque;stqr_client *c=job->client;
    stqr_u8 *plain=NULL,*next=NULL,*patch=NULL;size_t old_n=0,new_n=0,patch_n=0;
    stqr_options opt=job->options;
    if(error==-ENOENT){error=0;wire=NULL;wire_n=0;}
    else if(error)goto fail;
    else if(!wire_info){error=-EPROTO;goto fail;}
    if(wire){error=sq_decrypt_value(&c->crypto,job->id.bytes,wire,wire_n,&plain,&old_n);if(error)goto fail;}
    if((opt.absent&&wire)||(opt.has_length&&opt.length!=old_n)||
       (opt.has_compare&&(opt.compare_offset>old_n||opt.compare_size>old_n-opt.compare_offset||
        (opt.compare_size&&memcmp(plain+(size_t)opt.compare_offset,opt.compare,opt.compare_size))))){error=-EAGAIN;status=412;goto fail;}
    if(job->append_start)job->offset=old_n;
    if(job->offset>STQR_BUFFER_LIMIT||job->length>STQR_BUFFER_LIMIT-job->offset){error=-E2BIG;goto fail;}
    new_n=old_n;if(new_n<job->offset+job->length)new_n=(size_t)job->offset+job->length;
    job->result_length=new_n;
    if(!job->length){
        stqr_info info=wire_info?*wire_info:(stqr_info){0};info.length=old_n;
        sq_free(wire);if(plain)sq_secret_free(plain,old_n);
        encrypted_range_put_done(job,0,200,NULL,0,&info);return;
    }
    next=sq_alloc(new_n?new_n:1);if(!next){error=-ENOMEM;goto fail;}
    memset(next,0,new_n);if(old_n)memcpy(next,plain,old_n);
    memcpy(next+(size_t)job->offset,job->payload,job->length);
    size_t first=(size_t)(job->offset/SQ_PLAIN_BLOCK);
    size_t last=(size_t)((job->offset+job->length-1)/SQ_PLAIN_BLOCK);
    if(new_n>old_n&&first>old_n/SQ_PLAIN_BLOCK)first=old_n/SQ_PLAIN_BLOCK;
    size_t cipher_off=first*SQ_CIPHER_BLOCK;
    patch_n=0;
    for(size_t block=first;block<=last;block++){
        size_t block_n=new_n-block*SQ_PLAIN_BLOCK;
        if(block_n>SQ_PLAIN_BLOCK)block_n=SQ_PLAIN_BLOCK;
        patch_n+=block_n+SQ_FRAME_OVERHEAD;
    }
    if(patch_n>2U*SQ_CHUNK){error=-E2BIG;goto fail;}
    patch=sq_alloc(patch_n);if(!patch){error=-ENOMEM;goto fail;}
    size_t at=0;
    for(size_t block=first;block<=last;block++){
        size_t block_n=new_n-block*SQ_PLAIN_BLOCK;
        if(block_n>SQ_PLAIN_BLOCK)block_n=SQ_PLAIN_BLOCK;
        error=sq_frame_crypt(&c->crypto,job->id.bytes,block,next+block*SQ_PLAIN_BLOCK,
                             block_n,patch+at,0);
        if(error)goto fail;
        at+=block_n+SQ_FRAME_OVERHEAD;
    }
    opt.has_length=0;opt.has_compare=0;opt.compare=NULL;opt.compare_size=0;
    opt.absent=!wire;
    job->raw_started=1;
    c->crypto_internal=1;
    size_t old_patch_n=wire&&cipher_off<wire_n?wire_n-cipher_off:0;
    if(old_patch_n>patch_n)old_patch_n=patch_n;
    if(wire&&old_patch_n==patch_n){
        opt.has_length=job->options.has_length;opt.length=wire_n;
        error=sq_cipher_compare_guard(&job->options,wire,wire_n,0,0,&opt);
        if(error){c->crypto_internal=0;goto fail;}
        error=stqr_cas_async(c,job->id,0,cipher_off,(stqr_u8 *)wire+cipher_off,
                             patch_n,patch,patch_n,&opt,encrypted_range_put_done,job);
    }else{
        opt.has_length=!!wire;opt.length=wire_n;
        if(wire){
            size_t guard_at=(wire_n-1)/SQ_CIPHER_BLOCK*SQ_CIPHER_BLOCK;
            error=sq_cipher_compare_guard(&job->options,wire,wire_n,
                                          guard_at,wire_n-guard_at,&opt);
            if(error){c->crypto_internal=0;goto fail;}
        }
        error=async_put(c,job->id,cipher_off,patch,patch_n,&opt,1,
                        encrypted_range_put_done,job);
    }
    c->crypto_internal=0;
    if(error)goto fail;
    sq_secret_free(patch,patch_n);sq_secret_free(next,new_n);
    if(plain)sq_secret_free(plain,old_n);
    sq_free(wire);return;
fail:
    if(patch)sq_secret_free(patch,patch_n);
    if(next)sq_secret_free(next,new_n);
    if(plain)sq_secret_free(plain,old_n);
    sq_free(wire);
    encrypted_range_put_done(job,error,status,NULL,0,NULL);
}
static int encrypted_put_range_async(stqr_client *c,stqr_object_id id,stqr_u64 off,const void *p,size_t n,const stqr_options *o,stqr_u64 *append_start,stqr_completion cb,void *arg){
    if(!c||!o||(n&&!p)||n>SQ_CHUNK||n>~(stqr_u64)0-off||
       (o->has_compare&&o->compare_size&&!o->compare)||!c->encryption_ready)return -EINVAL;
    if(!append_start&&sq_aligned_range_fast(o,off,n)){
        stqr_u64 wire_length=0;int err=sq_cipher_length(o->length,&wire_length);
        if(err)return err;
        size_t blocks=n/SQ_PLAIN_BLOCK;
        if(blocks>(SIZE_MAX-n)/SQ_FRAME_OVERHEAD)return -E2BIG;
        size_t patch_n=n+blocks*SQ_FRAME_OVERHEAD;
        stqr_u8 *patch=sq_alloc(patch_n);if(!patch)return -ENOMEM;
        for(size_t block=0;block<blocks;block++){
            err=sq_frame_crypt(&c->crypto,id.bytes,off/SQ_PLAIN_BLOCK+block,
                               (const stqr_u8 *)p+block*SQ_PLAIN_BLOCK,
                               SQ_PLAIN_BLOCK,patch+block*SQ_CIPHER_BLOCK,0);
            if(err)break;
        }
        if(err){sq_secret_free(patch,patch_n);return err;}
        struct sq_encrypted_range_put *job=sq_alloc(sizeof(*job));
        if(!job){sq_secret_free(patch,patch_n);return -ENOMEM;}
        memset(job,0,sizeof(*job));job->client=c;job->id=id;job->options=*o;
        job->public_request=o->request_id;job->result_length=o->length;
        job->allocation=sizeof(*job);job->complete=cb;job->arg=arg;
        stqr_options raw=*o;raw.length=wire_length;
        c->crypto_internal=1;
        err=async_put(c,id,off/SQ_PLAIN_BLOCK*SQ_CIPHER_BLOCK,patch,patch_n,
                      &raw,1,encrypted_range_put_done,job);
        c->crypto_internal=0;
        sq_secret_free(patch,patch_n);
        if(err)sq_free(job);
        return err;
    }
    if(o->compare_size>SIZE_MAX-sizeof(struct sq_encrypted_range_put)-n)return -E2BIG;
    size_t allocation=sizeof(struct sq_encrypted_range_put)+n+(o->has_compare?o->compare_size:0);
    struct sq_encrypted_range_put *job=sq_alloc(allocation);if(!job)return -ENOMEM;
    memset(job,0,sizeof(*job));job->client=c;job->id=id;job->options=*o;
    job->public_request=o->request_id;
    job->offset=off;job->length=n;job->allocation=allocation;
    job->complete=cb;job->arg=arg;job->append_start=append_start;
    if(n)memcpy(job->payload,p,n);
    if(o->has_compare&&o->compare_size){memcpy(job->payload+n,o->compare,o->compare_size);job->options.compare=job->payload+n;}
    c->crypto_internal=1;
    int err=stqr_get_async(c,id,encrypted_range_put_read,job);
    c->crypto_internal=0;
    if(err)sq_secret_free(job,allocation);
    return err;
}
int stqr_put_range_async(stqr_client *c,stqr_object_id id,stqr_u64 off,const void *p,size_t n,const stqr_options *o){
    if(c&&c->encrypted&&!c->crypto_internal)return encrypted_put_range_async(c,id,off,p,n,o,NULL,NULL,NULL);
    return async_put(c,id,off,p,n,o,1,NULL,NULL);
}
int stqr_put_result_async(stqr_client *c,stqr_object_id id,const void *p,size_t n,const stqr_options *o,stqr_completion cb,void *arg){
    if(!cb)return -EINVAL;
    if(c&&c->encrypted&&!c->crypto_internal)return encrypted_put_async(c,id,p,n,o,cb,arg);
    return async_put(c,id,0,p,n,o,0,cb,arg);
}
int stqr_put_range_result_async(stqr_client *c,stqr_object_id id,stqr_u64 off,const void *p,size_t n,const stqr_options *o,stqr_completion cb,void *arg){
    if(!cb)return -EINVAL;
    if(c&&c->encrypted&&!c->crypto_internal)return encrypted_put_range_async(c,id,off,p,n,o,NULL,cb,arg);
    return async_put(c,id,off,p,n,o,1,cb,arg);
}
static int async_connection_sync_cut(stqr_client *,stqr_completion,void *,stqr_u64,int,stqr_u64);
static void async_sync_done(void *arg,int error,int status,void *data,size_t n,const stqr_info *info) {
    struct async_sync_group *g=arg;(void)n;(void)info;sq_free(data);
    if(error&&!g->error){g->error=error;g->status=status;}
    if(--g->pending==0 && (!g->error || g->status==301 || g->status==302)) {
        unsigned i;int retry=0;struct sq_async *p;
        for(i=0;i<64;i++)for(p=g->client->async[i];p;p=p->next)
            if(p->fire&&p->sequence<=g->cut&&!p->error&&p->redirects){retry=1;break;}
        if(retry) {
            int result;g->pending=1;g->error=0;g->status=0;
            result=async_connection_sync_cut(g->client,async_sync_done,g,g->cut,g->recover,g->deadline);
            if(!result)return;
            g->pending=0;g->error=result;
        }
    }
    if(g->pending==0&&!g->error&&g->proofs) {
        g->pending=1;g->next=g->client->sync_waiting;g->client->sync_waiting=g;
        if(g->client->readable)g->client->readable(g->client->readable_arg);
        return;
    }
    if(g->pending==0){stqr_completion cb=g->complete;void *user=g->arg;int err=g->error,s=g->error?g->status:200;async_sync_free(g);cb(user,err,s,NULL,0,NULL);}
}
/* A result-bearing request can redirect after barrier submission. Join that
 * finite logical prefix before fencing its eventual owners. Later result jobs
 * are not prerequisites. The logical join is event driven; legacy checkpoint
 * requests retain their existing synchronous fallback. */
static int async_prior_results(stqr_client *c,stqr_u64 cut) {
    for(unsigned i=0;i<64;i++)for(struct sq_async *p=c->async[i];p;p=p->next)
        if((!p->fire || p->body.lookup) && p->op!=0x122 && p->op!=0x119 && p->sequence<=cut)return 1;
    return 0;
}
static void async_sync_start(struct async_sync_group *g) {
    stqr_client *c=g->client;struct sq_channel *s,*original;int err=0;
    if(any_lost(c)){async_sync_done(g,-ESTALE,0,NULL,0,NULL);return;}
    save_channel(c);original=c->active;
    for(s=c->channels;s;s=s->next) {
        struct buf b={0};stqr_id rid={{0}};
        if(!s->socket) {
            struct sq_async proof={.complete=async_sync_done,.arg=g,.channel=s,.op=0x119};
            struct sq_prefix *extra=s->detached_extra;
            proof.mark=s->pending;
            if(proof.mark.sequence&&!async_sync_recover(c,&proof,-ENOTCONN,0)&&!g->error)g->error=-ENOTCONN;
            proof.mark=s->detached;
            while(proof.mark.sequence) {
                if(!async_sync_recover(c,&proof,-ENOTCONN,0)&&!g->error)g->error=-ENOTCONN;
                if(!extra)break;
                proof.mark=extra->mark;extra=extra->next;
            }
            for(struct async_sync_proof *p=g->proofs;p;p=p->next)if(p->owner==s){s->receive_error=-ENOTCONN;break;}
            continue;
        }
        load_channel(c,s);
        if(c->capabilities&STQR_CAP_CONNECTION_SYNC){
            struct sq_prefix *extra=c->detached_extra;
            stqr_commit_mark mark=c->detached_mark;
            while(mark.sequence){
                put(&b,c->bucket.bytes,16);put(&b,mark.boot.bytes,16);number(&b,mark.sequence,8);
                g->pending++;
                err=async_submit(c,0x119,&b,rid,(stqr_object_id){{0}},0,0,0,0,async_sync_done,g);
                drop(&b);
                if(err){g->pending--;if(!g->error){g->error=err;g->status=0;}}
                if(!extra)break;
                mark=extra->mark;extra=extra->next;
            }
        }
        g->pending++;
        if(c->capabilities&STQR_CAP_CONNECTION_SYNC)err=async_submit(c,0x122,&b,rid,(stqr_object_id){{0}},0,0,0,0,async_sync_done,g);
        else {err=sync_active(c);async_sync_done(g,err,c->status,NULL,0,NULL);err=0;}
        save_channel(c);if(err){g->pending--;if(!g->error){g->error=err;g->status=0;}}
    }
    load_channel(c,original);async_sync_done(g,0,200,NULL,0,NULL);
}
static void async_sync_recovery_start(struct async_sync_group *g) {
    stqr_client *c=g->client;struct sq_channel *original=c->active;
    while(g->proofs) {
        struct async_sync_proof *proof=g->proofs;g->proofs=proof->next;
        struct buf body={0};stqr_id rid={{0}};
        load_channel(c,proof->owner);
        put(&body,c->bucket.bytes,16);put(&body,proof->mark.boot.bytes,16);number(&body,proof->mark.sequence,8);
        g->pending++;
        int err=async_submit(c,0x119,&body,rid,(stqr_object_id){{0}},0,0,0,0,async_sync_done,g);
        drop(&body);save_channel(c);
        if(err) {
            g->pending--;
            if(g->recover&&async_sync_transport_error(err)&&!any_lost(c)&&!c->closing) {
                proof->next=g->proofs;g->proofs=proof;break;
            }
            if(!g->error){g->error=err;g->status=0;}
        }
        sq_free(proof);
    }
    load_channel(c,original);async_sync_done(g,0,200,NULL,0,NULL);
}
static int async_sync_recovery_ready(struct async_sync_group *g) {
    for(struct async_sync_proof *proof=g->proofs;proof;proof=proof->next)
        if(!proof->owner->socket)return 0;
    return 1;
}
static void async_sync_cancel_all(stqr_client *c,int error) {
    while(c->sync_waiting) {
        struct async_sync_group *g=c->sync_waiting;c->sync_waiting=g->next;
        stqr_completion cb=g->complete;void *arg=g->arg;
        async_sync_free(g);cb(arg,error,0,NULL,0,NULL);
    }
}
static int async_sync_has_owner(struct async_sync_group *g,struct sq_channel *owner) {
    for(struct async_sync_proof *proof=g->proofs;proof;proof=proof->next)
        if(proof->owner==owner)return 1;
    return 0;
}
static void async_sync_reconnect_failure(stqr_client *c,struct sq_channel *owner,int error) {
    if(!owner||async_sync_transport_error(error)||error==-ECONNREFUSED||error==-EHOSTUNREACH||error==-ENETUNREACH||error==-EAGAIN)return;
    struct async_sync_group **at=&c->sync_waiting;
    while(*at) {
        struct async_sync_group *g=*at;
        if(!async_sync_has_owner(g,owner)){at=&g->next;continue;}
        *at=g->next;stqr_completion cb=g->complete;void *arg=g->arg;
        async_sync_free(g);cb(arg,error,0,NULL,0,NULL);
    }
    /* Another owner's wire callback may still own this same logical group. */
    for(unsigned i=0;i<64;i++)for(struct sq_async *p=c->async[i];p;p=p->next)
        if(p->complete==async_sync_done) {
            struct async_sync_group *g=p->arg;
            if(!g->error&&async_sync_has_owner(g,owner)){g->error=error;g->status=0;}
        }
}
static void async_sync_progress(stqr_client *c) {
    struct async_sync_group **at=&c->sync_waiting;
    /* A legacy synchronous fence can dispatch normal async completions. Those
     * completions may release another group, but must not nest a reply loop. */
    if(c->sync_progressing||c->breaking||c->closing)return;
    c->sync_progressing=1;
    while(*at) {
        struct async_sync_group *g=*at;
        if(g->proofs&&any_lost(c)) {
            *at=g->next;stqr_completion cb=g->complete;void *arg=g->arg;
            async_sync_free(g);cb(arg,-ESTALE,0,NULL,0,NULL);at=&c->sync_waiting;continue;
        }
        if(async_prior_results(c,g->cut)||(g->proofs&&!async_sync_recovery_ready(g))){at=&g->next;continue;}
        *at=g->next;g->next=NULL;
        if(g->proofs)async_sync_recovery_start(g);else async_sync_start(g);
        /* Legacy barriers may dispatch other completed requests while waiting. */
        at=&c->sync_waiting;
    }
    c->sync_progressing=0;
}
static void async_sync_cancel(stqr_client *c,struct sq_channel *channel,int error) {
    struct async_sync_group **at=&c->sync_waiting;
    while(*at) {
        struct async_sync_group *g=*at;int affected=any_lost(c);
        for(unsigned i=0;i<64&&!affected;i++)for(struct sq_async *p=c->async[i];p;p=p->next)
            if(p->channel==channel && p->op!=0x122 && p->sequence<=g->cut){affected=1;break;}
        /* Evicting a clean unrelated channel does not cancel this prefix. */
        if(!affected){at=&g->next;continue;}
        *at=g->next;
        stqr_completion cb=g->complete;void *arg=g->arg;
        async_sync_free(g);cb(arg,error,0,NULL,0,NULL);
    }
}
static int async_connection_sync_cut(stqr_client *c,stqr_completion cb,void *arg,stqr_u64 cut,int recover,stqr_u64 deadline) {
    struct async_sync_group *g;int err;
    if(!c||!cb)return -EINVAL;
    if(any_lost(c))return -ESTALE;
    err=ensure_channel(c);if(err)return err;
    g=sq_alloc(sizeof(*g));if(!g)return -ENOMEM;
    g->client=c;g->complete=cb;g->arg=arg;g->pending=1;g->cut=cut;g->recover=recover;g->deadline=deadline;
    g->next=c->sync_waiting;c->sync_waiting=g;
    async_sync_progress(c);return 0;
}
int stqr_connection_sync_async(stqr_client *c,stqr_completion cb,void *arg) {
    return async_connection_sync_cut(c,cb,arg,c?c->async_sequence:0,1,0);
}

int stqr_reconcile_cas_async(stqr_client *c,stqr_id original,stqr_completion cb,void *arg) {
    const stqr_u8 *image;size_t n;stqr_options options={0};struct sq_unknown *u;
    if(!c||!cb||!accepted_visibility_enabled(c))return -EINVAL;
    u=unknown_find(c,original);
    if(!u)return -ENOENT;
    if(!unknown_quiet(u,c->active))return -ESTALE;
    int err=unknown_cas_image(u,&image,&n);if(err)return err;
    options.request_id=original;options.accepted=1;options.has_length=1;options.length=n;
    return stqr_cas_async(c,u->object,1,0,image,n,image,n,&options,cb,arg);
}

int stqr_append_async(stqr_client *c,stqr_object_id id,const void *data,size_t n,const stqr_options *o,stqr_u64 *start,stqr_completion cb,void *arg) {
    struct buf b={0};int err;
    if(!c||!o||!start||!cb||(n&&!data)||n>SQ_CHUNK)return -EINVAL;
    if(c->encrypted&&!c->crypto_internal){
        err=sq_append_attempt_record(c,o->request_id);if(err)return err;
        err=encrypted_put_range_async(c,id,0,data,n,o,start,cb,arg);
        if(err)sq_append_attempt_forget(c,o->request_id);
        return err;
    }
    reference(c,&b,id);err=options(&b,o);
    if(!err){number(&b,0,1);number(&b,n,8);blob(&b,data,n);err=async_submit(c,0x104,&b,o->request_id,id,1+!!o->accepted,0,0,n,cb,arg);}
    if(!err)async_find(c,o->request_id.bytes)->append_start=start;
    drop(&b);return err;
}
static void encrypted_trunc_read(void *opaque,int error,int status,void *wire,size_t wire_n,const stqr_info *wire_info){
    struct sq_encrypted_range_put *job=opaque;stqr_client *c=job->client;
    stqr_u8 *plain=NULL,*next=NULL,*next_wire=NULL;size_t old_n=0,new_n=0,next_wire_n=0;
    stqr_options opt=job->options;
    if(error==-ENOENT){error=0;wire=NULL;wire_n=0;}
    else if(error)goto fail;
    else if(!wire_info){error=-EPROTO;goto fail;}
    if(wire){error=sq_decrypt_value(&c->crypto,job->id.bytes,wire,wire_n,&plain,&old_n);if(error)goto fail;}
    if((opt.absent&&wire)||(opt.has_length&&opt.length!=old_n)||
       (opt.has_compare&&(opt.compare_offset>old_n||opt.compare_size>old_n-opt.compare_offset||
        (opt.compare_size&&memcmp(plain+(size_t)opt.compare_offset,opt.compare,opt.compare_size))))){error=-EAGAIN;status=412;goto fail;}
    if((job->full_put&&job->length>STQR_BUFFER_LIMIT)||
       (!job->full_put&&job->offset>STQR_BUFFER_LIMIT)){error=-E2BIG;goto fail;}
    new_n=job->full_put?job->length:(size_t)job->offset;job->result_length=new_n;
    next=sq_alloc(new_n?new_n:1);if(!next){error=-ENOMEM;goto fail;}
    memset(next,0,new_n);
    if(job->full_put){if(new_n)memcpy(next,job->payload,new_n);}
    else if(old_n){size_t copy=old_n<new_n?old_n:new_n;if(copy)memcpy(next,plain,copy);}
    error=sq_encrypt_value(&c->crypto,job->id.bytes,next,new_n,&next_wire,&next_wire_n);
    if(error)goto fail;
    if(next_wire_n>STQR_BUFFER_LIMIT-512U){error=-E2BIG;goto fail;}
    opt.has_length=wire&&job->options.has_length;opt.length=wire_n;
    opt.has_compare=0;opt.compare=NULL;opt.compare_size=0;opt.absent=!wire;
    if(job->full_put){
        if(wire){error=sq_cipher_compare_guard(&job->options,wire,wire_n,0,0,&opt);
            if(error)goto fail;}
        c->crypto_internal=1;
        error=async_put(c,job->id,0,next_wire,next_wire_n,&opt,0,
                        encrypted_range_put_done,job);
        c->crypto_internal=0;
    }else if(!wire){
        c->crypto_internal=1;
        error=async_put(c,job->id,0,next_wire,next_wire_n,&opt,0,
                        encrypted_range_put_done,job);
        c->crypto_internal=0;
    }else if(wire_n<=2U*SQ_CHUNK&&next_wire_n<=2U*SQ_CHUNK){
        c->crypto_internal=1;
        error=stqr_cas_async(c,job->id,1,0,wire,wire_n,next_wire,next_wire_n,
                             &opt,encrypted_range_put_done,job);
        c->crypto_internal=0;
    }else if(new_n>old_n){
        size_t first=old_n/SQ_PLAIN_BLOCK;
        size_t cipher_off=first*SQ_CIPHER_BLOCK;
        size_t guard_at=(wire_n-1)/SQ_CIPHER_BLOCK*SQ_CIPHER_BLOCK;
        opt.has_length=1;opt.length=wire_n;
        error=sq_cipher_compare_guard(&job->options,wire,wire_n,
                                      guard_at,wire_n-guard_at,&opt);
        if(error)goto fail;
        c->crypto_internal=1;
        error=async_put(c,job->id,cipher_off,next_wire+cipher_off,
                        next_wire_n-cipher_off,&opt,1,encrypted_range_put_done,job);
        c->crypto_internal=0;
    }else{
        size_t target_frame=(new_n/SQ_PLAIN_BLOCK)*SQ_CIPHER_BLOCK;
        size_t keep=new_n<SQ_PLAIN_BLOCK?SQ_CIPHER_BLOCK:target_frame;
        size_t guard_at=target_frame<wire_n?target_frame:wire_n-SQ_CIPHER_BLOCK;
        size_t guard_n=wire_n-guard_at;if(guard_n>SQ_CIPHER_BLOCK)guard_n=SQ_CIPHER_BLOCK;
        if(keep>wire_n){error=-EBADMSG;goto fail;}
        if(keep!=next_wire_n){
            job->final_off=new_n<SQ_PLAIN_BLOCK?0:keep;
            job->final_n=new_n<SQ_PLAIN_BLOCK?next_wire_n:next_wire_n-keep;
            job->final_wire=sq_alloc(job->final_n);
            if(!job->final_wire){error=-ENOMEM;goto fail;}
            memcpy(job->final_wire,next_wire+job->final_off,job->final_n);
            if(new_n<SQ_PLAIN_BLOCK){
                job->guard_n=SQ_CIPHER_BLOCK;job->guard_frame=sq_alloc(job->guard_n);
                if(!job->guard_frame){error=-ENOMEM;goto fail;}
                memcpy(job->guard_frame,wire,job->guard_n);
            }
        }
        opt.has_length=1;opt.length=wire_n;opt.absent=0;
        error=sq_cipher_compare_guard(&job->options,wire,wire_n,guard_at,guard_n,&opt);
        if(error)goto fail;
        c->crypto_internal=1;
        error=stqr_trunc_async(c,job->id,keep,&opt,encrypted_trunc_stage_done,job);
        c->crypto_internal=0;
    }
    if(error)goto fail;
    sq_secret_free(next_wire,next_wire_n);sq_secret_free(next,new_n);
    if(plain)sq_secret_free(plain,old_n);
    sq_free(wire);return;
fail:
    if(next_wire)sq_secret_free(next_wire,next_wire_n);
    if(next)sq_secret_free(next,new_n);
    if(plain)sq_secret_free(plain,old_n);
    sq_free(wire);
    encrypted_range_put_done(job,error,status,NULL,0,NULL);
}
int stqr_trunc_async(stqr_client *c,stqr_object_id id,stqr_u64 n,const stqr_options *o,stqr_completion cb,void *arg) {
    struct buf b={0};int err;if(!c||!o||!cb)return -EINVAL;
    if(c->encrypted&&!c->crypto_internal){
        if(!c->encryption_ready||(o->has_compare&&o->compare_size&&!o->compare))return -EINVAL;
        if(o->compare_size>SIZE_MAX-sizeof(struct sq_encrypted_range_put))return -E2BIG;
        size_t allocation=sizeof(struct sq_encrypted_range_put)+(o->has_compare?o->compare_size:0);
        struct sq_encrypted_range_put *job=sq_alloc(allocation);if(!job)return -ENOMEM;
        memset(job,0,sizeof(*job));job->client=c;job->id=id;job->options=*o;
        job->offset=n;job->allocation=allocation;job->complete=cb;job->arg=arg;
        if(o->has_compare&&o->compare_size){memcpy(job->payload,o->compare,o->compare_size);job->options.compare=job->payload;}
        c->crypto_internal=1;err=stqr_get_async(c,id,encrypted_trunc_read,job);c->crypto_internal=0;
        if(err)sq_secret_free(job,allocation);
        return err;
    }
    reference(c,&b,id);number(&b,n,8);err=options(&b,o);
    if(!err)err=async_submit(c,0x105,&b,o->request_id,id,1+!!o->accepted,0,0,n,cb,arg);
    drop(&b);return err;
}
static int encrypted_put_guarded_async(stqr_client *c,stqr_object_id id,const void *data,size_t n,
                                       const stqr_options *o,stqr_completion cb,void *arg){
    if((n&&!data)||(o->has_compare&&o->compare_size&&!o->compare)||
       n>STQR_BUFFER_LIMIT||o->compare_size>SIZE_MAX-sizeof(struct sq_encrypted_range_put)-n)return -EINVAL;
    size_t allocation=sizeof(struct sq_encrypted_range_put)+n+(o->has_compare?o->compare_size:0);
    struct sq_encrypted_range_put *job=sq_alloc(allocation);if(!job)return -ENOMEM;
    memset(job,0,sizeof(*job));job->client=c;job->id=id;job->options=*o;
    job->length=n;job->full_put=1;job->allocation=allocation;job->complete=cb;job->arg=arg;
    if(n)memcpy(job->payload,data,n);
    if(o->has_compare&&o->compare_size){memcpy(job->payload+n,o->compare,o->compare_size);job->options.compare=job->payload+n;}
    c->crypto_internal=1;
    int err=stqr_get_async(c,id,encrypted_trunc_read,job);
    c->crypto_internal=0;
    if(err)sq_secret_free(job,allocation);
    return err;
}
int stqr_scan_objects_async(stqr_client *c,const stqr_object_id *after,unsigned limit,stqr_object_page *out,stqr_completion cb,void *arg) {
    struct buf b={0};stqr_id rid={{0}};int err;
    if(!c||!out||!cb||!limit||limit>1000)return -EINVAL;
    err=stqr_request_id(&rid);if(err)return err;
    reference(c,&b,(stqr_object_id){{0}});number(&b,!!after,1);
    if(after&&c->encrypted){stqr_u8 wire[32];err=sq_crypt_id(&c->crypto,after->bytes,wire,0);if(err){drop(&b);return err;}put(&b,wire,32);}
    else if(after)put(&b,after->bytes,32);
    number(&b,limit,4);
    err=async_submit(c,0x117,&b,rid,(stqr_object_id){{0}},0,0,!!after,limit,cb,arg);
    if(!err)async_find(c,rid.bytes)->page=out;
    drop(&b);return err;
}
int stqr_bucket_access_async(stqr_client *c,stqr_u32 *out,stqr_completion cb,void *arg) {
    struct buf b={0};stqr_id rid={{0}};char selector[33];int err;
    if(!c||!out||!cb)return -EINVAL;
    err=stqr_request_id(&rid);if(err)return err;hex(c->bucket.bytes,16,selector);blob(&b,selector,32);
    err=async_submit(c,0x10c,&b,rid,(stqr_object_id){{0}},0,0,0,0,cb,arg);
    if(!err)async_find(c,rid.bytes)->permissions=out;
    drop(&b);return err;
}
