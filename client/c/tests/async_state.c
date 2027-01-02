/* SPDX-License-Identifier: GPL-3.0-only */
/* Deterministic protocol-state regressions: no live socket or fault timing. */
/* A deterministic WebSocket peer counts actual emitted protocol fences.
 * Crypto/allocation/time remain the normal userspace port implementation. */
#define sq_alloc policy_alloc
#define sq_send policy_send
#define sq_recv policy_recv
#define sq_recv_some policy_recv_some
#define sq_wait policy_wait
#define sq_connect policy_connect
#define sq_disconnect policy_disconnect
#include "../src/core.c"
#undef sq_alloc
#undef sq_send
#undef sq_recv
#undef sq_recv_some
#undef sq_wait
#undef sq_connect
#undef sq_disconnect
#include <assert.h>
#include <stdbool.h>
#include <stdio.h>
void *sq_alloc(size_t n);
static int reject_allocation;
void *policy_alloc(size_t n) {return reject_allocation?NULL:sq_alloc(n);}
enum lookup_case { ROUTED, UNAVAILABLE, DISCONNECTED, NO_OWNER, LOOP };
struct route_trace { int write; enum lookup_case fail; unsigned step; stqr_id id; };
static struct buf pair_patch(const stqr_u8 *bucket) {
    struct buf patch={0};stqr_u8 zeros[32]={0},owner[16]={1},hint[50]={2},volume[16]={3};
    number(&patch,1,8);number(&patch,1,8);number(&patch,42,8);put(&patch,bucket,16);
    put(&patch,zeros,32);number(&patch,1,1);put(&patch,zeros,32);varint(&patch,1);
    put(&patch,zeros,32);number(&patch,0,2);number(&patch,1,8);number(&patch,1,8);number(&patch,0,1);put(&patch,zeros,16);
    varint(&patch,1);put(&patch,owner,16);put(&patch,volume,16);number(&patch,0,8);
    varint(&patch,2);put(&patch,owner,16);varint(&patch,1);blob(&patch,"http://owner-a:80",17);
    put(&patch,hint,16);varint(&patch,1);blob(&patch,"http://owner-b:80",17);varint(&patch,0);
    return patch;
}
struct stqr_socket { struct route_trace *trace; struct buf replies,held,space_held; unsigned calls[512],pongs; stqr_u64 sequence,reply_length; unsigned boot,read_mark_tag,through_boots;int closed,hold,redirect,hold_through,through_status,hold_space,fail_space_send,fail_send,send_error,fail_call,expect_retired_before_subscribe,interrupt_wait,interrupt_recv;unsigned sends; int fence_status,hold_fence,through_exact; unsigned fence_failures,through_failures; stqr_u8 fence_id[16],through_id[16],through_body[40]; int fence_id_changed,through_id_changed,through_body_changed; };
int policy_connect(struct stqr_socket **out,const char *host,unsigned port,unsigned ms) {
    (void)out;(void)host;(void)port;(void)ms;return -EOPNOTSUPP;
}
int policy_send(struct stqr_socket *socket,const void *data,size_t size) {
    if(socket->fail_send)return -EIO;
    socket->sends++;
    if(socket->send_error&&(!socket->fail_call||socket->sends==(unsigned)socket->fail_call))return socket->send_error;
    const stqr_u8 *wire=data;size_t at=2,n;struct buf input={0},message={0},headers={0},mark={0};
    if(size==6 && wire[0]==0x8a && wire[1]==0x80) { socket->pongs++; return 0; }
    assert(size>=6 && (wire[0]&15)==2 && (wire[1]&128));
    n=wire[1]&127;
    if(n==126){assert(size>=8);n=((size_t)wire[2]<<8)|wire[3];at=4;}
    if(n==127){assert(size>=14);n=0;for(unsigned i=0;i<8;i++)n=(n<<8)|wire[2+i];at=10;}
    assert(n<=SQ_WIRE && at+4+n==size);
    for(size_t i=0;i<n;i++){stqr_u8 b=wire[at+4+i]^wire[at+i%4];put(&input,&b,1);}
    assert(readnum(&input,1)==1);unsigned kind=(unsigned)readnum(&input,1);
    unsigned op=(unsigned)readnum(&input,2);const stqr_u8 *id=take(&input,16);assert(op<512 && id);
    socket->calls[op]++;
    if(op==0x108) {
        drop(&input);
        return SQ_SEND_NOT_SUBMITTED;
    }
    if(op==0x101) {
        /* The encrypted range probe reads one aligned block at index 255. */
        assert(take(&input,80));
        assert(readnum(&input,8)==255*SQ_CIPHER_BLOCK);
        assert(readnum(&input,8)==SQ_CIPHER_BLOCK);
        assert(!readnum(&input,1) && !done(&input));
        drop(&input);
        return SQ_SEND_NOT_SUBMITTED;
    }
    if(op==0x110&&socket->expect_retired_before_subscribe)assert(socket->calls[0x111]==(unsigned)socket->expect_retired_before_subscribe);
    if(op==0x11b && socket->fail_space_send){drop(&input);return socket->fail_space_send==1?SQ_SEND_NOT_SUBMITTED:-EINTR;}
    if(kind==4){assert(op==0x118);drop(&input);return 0;}
    if(kind==0){
        assert(op==0x118 || op==0x111 || op==0x114);
        if(op==0x111){assert(!zero(id,16));assert(input.n-input.pos==16);}
        drop(&input);return 0;
    }
    assert(kind==1);
    struct route_trace *trace=socket->trace;
    if(trace) {
        assert(input.n-input.pos>=48 && input.p[input.pos]==1 && input.p[input.pos+16]==7);
        if(op==0x10b) {
            assert(!trace->step && input.n-input.pos==48);
        } else {
            assert(op==(trace->write?0x106:0x100));
            assert(socket->boot==(trace->write?1+trace->step:2-trace->step%2));
            if(!trace->step&&!trace->write)memcpy(trace->id.bytes,id,16);
            assert(!zero(id,16)&&!memcmp(trace->id.bytes,id,16));
            if(++trace->step<(trace->write?2U:3U) || trace->fail==LOOP)socket->redirect=2;
        }
    }
    int redirected=socket->redirect && (trace || op==0x118);
    number(&message,1,1);number(&message,2,1);number(&message,op,2);put(&message,id,16);int response_status=redirected?(socket->redirect==2?302:301):(op==0x119 && socket->through_status?socket->through_status:200);
    if(op==0x122) {
        if(socket->calls[op]==1)memcpy(socket->fence_id,id,16);else if(memcmp(socket->fence_id,id,16))socket->fence_id_changed=1;
        if(socket->fence_status || socket->fence_failures){response_status=socket->fence_status?socket->fence_status:503;if(socket->fence_failures)socket->fence_failures--;}
    }
    if(op==0x119) {
        if(socket->calls[op]==1){memcpy(socket->through_id,id,16);memcpy(socket->through_body,input.p+input.pos,40);}
        else {if(memcmp(socket->through_id,id,16))socket->through_id_changed=1;if(memcmp(socket->through_body,input.p+input.pos,40))socket->through_body_changed=1;}
        if(socket->through_failures){response_status=503;socket->through_failures--;}
    }
    if(op==0x10b && trace->fail==UNAVAILABLE)response_status=404;
    varint(&message,response_status);
    if(redirected) {
        struct buf patch={0};stqr_u8 zeroes[32]={0},node[16]={2},volume[16]={3},runtime[16]={9};
        if(trace && socket->boot==2)node[0]=1;
        number(&patch,1,8);number(&patch,1,8);number(&patch,41,8);put(&patch,input.p+input.pos,16);
        put(&patch,zeroes,32);number(&patch,1,1);put(&patch,zeroes,32);varint(&patch,1);
        put(&patch,zeroes,32);number(&patch,0,2);number(&patch,1,8);number(&patch,1,8);number(&patch,0,1);put(&patch,runtime,16);
        varint(&patch,1);put(&patch,node,16);put(&patch,volume,16);number(&patch,0,1);number(&patch,0,1);number(&patch,0,2);number(&patch,0,4);
        varint(&patch,1);put(&patch,node,16);varint(&patch,1);blob(&patch,node[0]==1?"http://owner-a:80":"http://owner-b:80",17);varint(&patch,0);
        varint(&headers,1);varint(&headers,2);blob(&headers,patch.p,patch.n);drop(&patch);socket->redirect=0;
    }else if(op==0x10b) {
        stqr_u8 hint[50]={2};
        varint(&headers,1);varint(&headers,50);blob(&headers,hint,sizeof(hint));
    }else if(op==0x106)varint(&headers,0);
    else if(op==0x121 || op==0x118 || (op==0x100 && socket->read_mark_tag)) {
        if(op==0x121)assert(input.p[input.n-1]==1); /* accepted reference trailer */
        stqr_u8 boot[16]={1};boot[0]=(stqr_u8)(socket->boot?socket->boot:1);put(&mark,boot,16);number(&mark,++socket->sequence,8);
    varint(&headers,1);varint(&headers,op==0x100?socket->read_mark_tag:48);blob(&headers,mark.p,mark.n);
    }else { assert(op==0x122 || op==0x119 || op==0x11b || op==0x100 || op==0x107 || op==0x110);varint(&headers,0); }
    blob(&message,headers.p,headers.n);
    if(redirected) { /* A rejected original owner publishes no object result. */ }
    else if(op==0x10b){
        struct buf patch=pair_patch(input.p+input.pos);put(&message,patch.p,patch.n);drop(&patch);
    }else if(op==0x106){ /* Empty DELETE acknowledgement. */ }
    else if(op==0x121)number(&message,1,1);
    else if(op==0x118) {
        stqr_u8 runtime[16]={0};number(&message,socket->reply_length?socket->reply_length:4,8);number(&message,0,4);
        put(&message,runtime,16);number(&message,0,2);
    }else if(op==0x107){
        stqr_u8 runtime[16]={0};number(&message,4,8);number(&message,0,4);put(&message,runtime,16);number(&message,0,2);
    }else if(op==0x100 || op==0x110) {
        if(op==0x110){put(&message,input.p+input.pos+80,16);number(&message,1,8);}
        const char *payload=socket->read_mark_tag?NULL:"new!";size_t length=socket->read_mark_tag?0:4;
        stqr_u8 runtime[16]={0};
        number(&message,length,8);number(&message,0,4);
        put(&message,runtime,16);number(&message,0,2);
        number(&message,0,1);number(&message,length,8);blob(&message,payload,length);
    }else if(op==0x11b) {
        number(&message,1024,8);number(&message,4096,8);
        number(&message,3072,8);number(&message,2048,8);
        number(&message,4096,8);number(&message,1,1);
    }else {
        stqr_u8 boot[16]={1};stqr_u64 sequence=socket->sequence;
        boot[0]=(stqr_u8)(socket->boot?socket->boot:1);
        if(op==0x119){
            struct buf target={.p=input.p+input.pos+16,.n=24};stqr_commit_mark requested;
            assert(!decode_mark(&target,&requested));
            if(socket->through_exact||memcmp(requested.boot.bytes,boot,16)||sequence<requested.sequence)sequence=requested.sequence;
            memcpy(boot,requested.boot.bytes,16);if(boot[0]<32)socket->through_boots|=1U<<boot[0];
        }
        put(&message,boot,16);number(&message,sequence,8);
    }
    stqr_u8 frame[4]={0x82,0};size_t h=2;
    if(message.n<126)frame[1]=(stqr_u8)message.n;
    else{frame[1]=126;frame[2]=(stqr_u8)(message.n>>8);frame[3]=(stqr_u8)message.n;h=4;}
    struct buf *output=op==0x122&&socket->hold_fence?&socket->held:op==0x11b&&socket->hold_space?&socket->space_held:((socket->hold && op!=0x122 && op!=0x119) || (socket->hold_through && op==0x119)?&socket->held:&socket->replies);
    put(output,frame,h);put(output,message.p,message.n);
    drop(&input);drop(&message);drop(&headers);drop(&mark);return 0;
}
int policy_recv(struct stqr_socket *socket,void *out,size_t n) {
    if(n>socket->replies.n-socket->replies.pos)return -EIO;
    memcpy(out,socket->replies.p+socket->replies.pos,n);socket->replies.pos+=n;return 0;
}
int policy_recv_some(struct stqr_socket *socket,void *out,size_t n) {
    if(socket->interrupt_recv){socket->interrupt_recv=0;return -EINTR;}
    size_t available=socket->replies.n-socket->replies.pos;
    if(!available)return -EAGAIN;
    if(n>available)n=available;
    int err=policy_recv(socket,out,n);return err?err:(int)n;
}
int policy_wait(struct stqr_socket *socket,unsigned ms) {
    (void)ms;
    if(socket->interrupt_wait){socket->interrupt_wait=0;return -EINTR;}
    return socket->replies.pos<socket->replies.n;
}
void policy_disconnect(struct stqr_socket *socket) {if(socket){socket->closed=1;drop(&socket->replies);drop(&socket->held);drop(&socket->space_held);}}
struct result {int called,error,status;};
static void completed(void *arg,int error,int status,void *data,size_t n,const stqr_info *info) {
    struct result *r=arg;(void)n;(void)info;sq_free(data);
    r->called++;r->error=error;r->status=status;
}
static struct sq_async *ticket(stqr_client *c,struct sq_channel *channel,unsigned sequence,int fire) {
    struct sq_async *p=sq_alloc(sizeof(*p));unsigned h;assert(p);
    p->channel=channel;p->id.bytes[0]=(stqr_u8)sequence;p->sequence=sequence;p->fire=fire;
    p->op=p->wire_op=fire?0x118:0x122;p->cut=sequence-1;
    h=async_hash(p->id.bytes);p->next=c->async[h];c->async[h]=p;c->async_count++;return p;
}
static void failed_fence(int malformed) {
    stqr_client c={0};struct sq_channel channel={0};struct result r={0};struct buf response={0},headers={0};
    struct sq_async *good=ticket(&c,&channel,1,1),*bad=ticket(&c,&channel,2,1),*fence=ticket(&c,&channel,3,0);
    stqr_id good_id=good->id;int error=malformed?-EPROTO:status_errno(503);
    bad->error=-EEXIST;bad->status=409;fence->complete=completed;fence->arg=&r;
    c.active=&channel;channel.submitted=3;
    varint(&response,malformed?200:503);varint(&headers,0);blob(&response,headers.p,headers.n);
    /* A 200 without boot/cut is a malformed fence, not confirmation. */
    assert(async_dispatch(&c,2,0x122,fence->id.bytes,&response)==1);
    assert(r.called==1&&r.error==error&&r.status==(malformed?200:503));
    assert(c.async_count==1&&async_find(&c,good_id.bytes)==good);
    assert(!c.durability_lost);async_fail(&c,&channel,-ECONNRESET);
    assert(c.durability_lost&&c.async_count==0);
    drop(&response);drop(&headers);
}
static void successful_fence(void) {
    stqr_client c={0};struct sq_channel channel={0};struct result r={0};struct buf response={0},headers={0};stqr_u8 boot[16]={1};
    struct sq_async *bad=ticket(&c,&channel,1,1),*fence=ticket(&c,&channel,2,0);
    bad->error=-EEXIST;bad->status=409;fence->complete=completed;fence->arg=&r;c.active=&channel;
    varint(&response,200);varint(&headers,0);blob(&response,headers.p,headers.n);put(&response,boot,16);number(&response,1,8);
    assert(async_dispatch(&c,2,0x122,fence->id.bytes,&response)==1);
    assert(r.called==1&&r.error==-EEXIST&&r.status==409&&!c.async_count);
    drop(&response);drop(&headers);
}
static void confirmed_and_legacy_marks(void) {
    stqr_client c={0};struct sq_channel channel={0};struct buf mark={0};stqr_u8 boot[16]={1};
    c.active=&channel;c.capabilities=STQR_CAP_CONNECTION_SYNC|STQR_CAP_DURABILITY;
    put(&mark,boot,16);number(&mark,7,8);
    assert(!observe_mark(&c,&mark)&&c.pending_mark.sequence==7);
    mark.pos=0;assert(!confirm_mark(&c,&mark)&&!c.pending_mark.sequence&&c.synced_mark.sequence==7);
    async_fail(&c,&channel,-ECONNRESET);assert(!c.durability_lost&&!channel.lost);
    drop(&mark);put(&mark,boot,16);number(&mark,8,8);
    assert(!observe_mark(&c,&mark));async_fail(&c,&channel,-ECONNRESET);
    assert(!c.durability_lost&&!channel.lost&&c.detached_mark.sequence==8);
    mark.pos=0;assert(!confirm_mark(&c,&mark)&&!c.detached_mark.sequence&&!c.pending_mark.sequence&&c.synced_mark.sequence==8);
    memset(&c,0,sizeof(c));memset(&channel,0,sizeof(channel));
    c.active=&channel;c.capabilities=STQR_CAP_DURABILITY;
    mark.pos=0;assert(!observe_mark(&c,&mark));
    async_fail(&c,&channel,-ECONNRESET);
    assert(!c.durability_lost&&!channel.lost&&c.pending_mark.sequence==8);
    /* Legacy same-boot confirmation is still accepted after socket loss. */
    mark.pos=0;assert(!confirm_mark(&c,&mark)&&!c.pending_mark.sequence&&c.synced_mark.sequence==8);
    channel.pending=c.synced_mark;channel.capabilities=STQR_CAP_DURABILITY;
    c.active=NULL;async_fail(&c,&channel,-ECONNRESET);assert(!channel.lost);
    drop(&mark);
}
static void observation_and_capacity_never_sync(void) {
    stqr_client c={0};struct sq_channel a={0},b={0};stqr_commit_mark out;
    c.channels=c.active=&a;c.channel_count=SQ_CHANNEL_LIMIT;a.next=&b;
    c.pending_mark.sequence=3;c.pending_mark.boot.bytes[0]=1;
    b.pending.sequence=8;b.pending.boot.bytes[0]=2;
    assert(stqr_pending_mark(&c,&out)==-EOPNOTSUPP && !out.sequence);
    b.pending.boot.bytes[0]=1;
    assert(!stqr_pending_mark(&c,&out) && out.sequence==8);
    strcpy(a.authority,"original:80");strcpy(b.authority,"dirty:80");
    assert(select_endpoint(&c,"http://next:80")==-ENOSPC);
    assert(c.active==&a && a.pending.sequence==3 && b.pending.sequence==8);
}
static void dirty_owner_pool_preserves_explicit_cut(void) {
    struct stqr_socket sockets[SQ_CHANNEL_LIMIT]={0};
    struct sq_channel *owners[SQ_CHANNEL_LIMIT];struct result results[SQ_CHANNEL_LIMIT]={{0}},again={0},fence={0};
    stqr_client *c=sq_alloc(sizeof(*c));assert(c);c->bucket.bytes[0]=1;
    const stqr_u64 caps=STQR_CAP_DURABILITY|STQR_CAP_CONNECTION_SYNC;
    for(unsigned i=0;i<SQ_CHANNEL_LIMIT;i++) {
        struct sq_channel *owner=sq_alloc(sizeof(*owner));assert(owner);owners[i]=owner;
        owner->socket=&sockets[i];owner->capabilities=caps;sockets[i].boot=i+1;
        snprintf(owner->authority,sizeof(owner->authority),"owner-%u:80",i);
        owner->next=c->channels;c->channels=owner;c->channel_count++;
    }
    load_channel(c,owners[0]);
    for(unsigned i=0;i<SQ_CHANNEL_LIMIT;i++) {
        stqr_options options={.accepted=1};stqr_object_id object={{0}};object.bytes[0]=(stqr_u8)(i+1);
        options.request_id.bytes[0]=(stqr_u8)(i+1);save_channel(c);load_channel(c,owners[i]);
        assert(!stqr_cas_async(c,object,1,0,"old!",4,"new!",4,&options,completed,&results[i]));
        while(!results[i].called)assert(stqr_poll(c,0)>0);
        assert(!results[i].error && !sockets[i].calls[0x122]);
    }
    assert(select_endpoint(c,"http://one-more-owner:80")==-ENOSPC);
    for(unsigned i=0;i<SQ_CHANNEL_LIMIT;i++)assert(owners[i]->pending.sequence && !sockets[i].closed && !sockets[i].calls[0x122]);
    {
        stqr_options options={.accepted=1};stqr_object_id object={{127}};options.request_id.bytes[0]=127;
        save_channel(c);load_channel(c,owners[1]);
        assert(!stqr_cas_async(c,object,1,0,"old!",4,"new!",4,&options,completed,&again));
        while(!again.called)assert(stqr_poll(c,0)>0);
        assert(!again.error);
    }
    assert(!stqr_connection_sync_async(c,completed,&fence));
    while(!fence.called)assert(stqr_poll(c,0)>0);
    assert(!fence.error);
    for(unsigned i=0;i<SQ_CHANNEL_LIMIT;i++)assert(sockets[i].calls[0x122]==1);
    stqr_close(c);
    for(unsigned i=0;i<SQ_CHANNEL_LIMIT;i++)assert(sockets[i].closed && sockets[i].calls[0x122]==1);
}
static void release_held(struct stqr_socket *socket) {
    put(&socket->replies,socket->held.p,socket->held.n);drop(&socket->held);
}
static void legacy_sync_joins_result(void) {
    struct stqr_socket socket={0};stqr_client *c=sq_alloc(sizeof(*c));
    struct result result={0};stqr_options options={.accepted=1};stqr_object_id object={{7}};
    assert(c);c->socket=&socket;c->bucket.bytes[0]=1;c->capabilities=STQR_CAP_DURABILITY;options.request_id.bytes[0]=7;
    assert(!stqr_cas_async(c,object,1,0,"old!",4,"new!",4,&options,completed,&result));
    assert(!result.called && stqr_async_pending(c)==1);
    assert(!stqr_sync(c));
    assert(result.called==1 && !result.error && !stqr_async_pending(c));
    assert(socket.calls[0x119]>=1 && !socket.calls[0x122]);
    stqr_close(c);
}
static void redirected_result_precedes_fence(void) {
    struct stqr_socket a={.redirect=1},b={.boot=2,.hold=1};
    struct sq_channel *left=sq_alloc(sizeof(*left)),*right=sq_alloc(sizeof(*right));
    stqr_client *c=sq_alloc(sizeof(*c));struct result first={0},later={0},fence={0},later_fence={0};
    stqr_options options={.accepted=1};stqr_object_id object={{7}};
    assert(c&&left&&right);c->bucket.bytes[0]=1;c->channels=left;left->next=right;c->channel_count=2;
    left->socket=&a;right->socket=&b;left->capabilities=right->capabilities=STQR_CAP_DURABILITY|STQR_CAP_CONNECTION_SYNC;
    strcpy(left->authority,"owner-a:80");strcpy(right->authority,"owner-b:80");load_channel(c,left);
    options.request_id.bytes[0]=7;
    assert(!stqr_cas_async(c,object,1,0,"old!",4,"new!",4,&options,completed,&first));
    assert(!stqr_connection_sync_async(c,completed,&fence));
    assert(!fence.called);
    for(unsigned i=0;i<8;i++){int n=stqr_poll(c,0);assert(n>=0);if(!n)break;}
    assert(b.calls[0x118]==1 && !first.called && !fence.called);
    release_held(&b);
    save_channel(c);load_channel(c,right);options.request_id.bytes[0]=8;object.bytes[0]=8;
    assert(!stqr_cas_async(c,object,1,0,"old!",4,"new!",4,&options,completed,&later));
    assert(!stqr_connection_sync_async(c,completed,&later_fence));
    for(unsigned i=0;i<32&&!fence.called;i++)assert(stqr_poll(c,0)>=0);
    assert(first.called==1&&!first.error && fence.called==1&&!fence.error);
    assert(!later.called && !later_fence.called && a.calls[0x122]>=1 && b.calls[0x122]>=1);
    unsigned left_fences=a.calls[0x122],right_fences=b.calls[0x122];
    stqr_close(c);
    assert(later.called==1&&later.error==-EINPROGRESS && fence.called==1);
    assert(later_fence.called==1&&later_fence.error==-ECONNRESET);
    assert(a.calls[0x122]==left_fences&&b.calls[0x122]==right_fences);
}
/* A real browser's STATFS used the synchronous wrapper on the shared client.
 * Its read loop can receive an older asynchronous CAS redirect first. That
 * redirect must not move the STATFS receive to the CAS's new owner socket. */
static void synchronous_space_keeps_reply_owner(void) {
    struct stqr_socket a={.redirect=2},b={.boot=2};
    struct sq_channel *left=sq_alloc(sizeof(*left)),*right=sq_alloc(sizeof(*right));
    stqr_client *c=sq_alloc(sizeof(*c));struct result result={0};
    stqr_options options={.accepted=1};stqr_object_id object={{7}};stqr_space space={0};
    assert(c&&left&&right);c->bucket.bytes[0]=1;c->channels=left;left->next=right;c->channel_count=2;
    left->socket=&a;right->socket=&b;left->capabilities=right->capabilities=STQR_CAP_DURABILITY|STQR_CAP_CONNECTION_SYNC;
    strcpy(left->authority,"owner-a:80");strcpy(right->authority,"owner-b:80");load_channel(c,left);
    options.request_id.bytes[0]=7;
    assert(!stqr_cas_async(c,object,1,0,"old!",4,"new!",4,&options,completed,&result));
    assert(!stqr_bucket_space(c,&space));
    assert(!c->routes); /* A temporary CAS redirect cannot move the range. */
    assert(space.used==1024&&space.total==4096&&space.free==3072&&space.available==2048&&space.quota_limited);
    assert(c->active==left&&a.calls[0x11b]==1&&!b.calls[0x11b]&&b.calls[0x118]==1);
    for(unsigned i=0;i<8&&!result.called;i++)assert(stqr_poll(c,0)>=0);
    assert(result.called==1&&!result.error&&!stqr_async_pending(c));
    assert(!a.calls[0x122]&&!b.calls[0x122]&&!a.calls[0x119]&&!b.calls[0x119]);
    stqr_close(c);
}
/* Same-boot accepted ACKs survive a dropped socket. A replacement socket's
 * empty ConnectionSync cannot certify them: explicit sync also joins their
 * boot-qualified SyncThrough, without forcing anything during reconnect. */
static void acknowledged_prefix_recovers(int failure,int through_first) {
    struct stqr_socket old={0},replacement={.sequence=8,.hold_through=1};
    struct sq_channel *owner=sq_alloc(sizeof(*owner));
    stqr_client *c=sq_alloc(sizeof(*c));struct result fence={0};
    assert(c&&owner);c->bucket.bytes[0]=1;c->channels=owner;c->channel_count=1;
    owner->socket=&old;owner->capabilities=STQR_CAP_DURABILITY|STQR_CAP_CONNECTION_SYNC;
    strcpy(owner->authority,"owner-a:80");load_channel(c,owner);
    c->pending_mark.boot.bytes[0]=1;c->pending_mark.sequence=7;
    broken(c);save_channel(c);
    assert(!c->durability_lost&&!owner->lost&&owner->detached.sequence==7);
    assert(!old.calls[0x119]&&!old.calls[0x122]);
    /* The transport has reconnected without requesting durability. */
    c->socket=&replacement;save_channel(c);
    assert(!replacement.calls[0x119]&&!replacement.calls[0x122]);
    if(failure)replacement.through_status=failure;
    if(through_first)replacement.hold_through=0;
    assert(!stqr_connection_sync_async(c,completed,&fence));
    assert(replacement.calls[0x119]==1&&replacement.calls[0x122]==1);
    if(!through_first) {
        assert(stqr_poll(c,0)>0); /* Only the new socket's fence replied. */
        assert(!fence.called&&!c->pending_mark.sequence&&c->detached_mark.sequence==7);
        release_held(&replacement);
    }
    for(unsigned i=0;i<8&&!fence.called;i++)assert(stqr_poll(c,0)>=0);
    assert(fence.called==1);
    if(failure) {
        assert(fence.error==status_errno(failure));
        assert(!c->pending_mark.sequence&&c->detached_mark.sequence==7);
        if(failure==410) {
            /* New server incarnation cannot certify an old mark. */
            struct buf mark={0};stqr_u8 boot[16]={2};put(&mark,boot,16);number(&mark,9,8);
            assert(!observe_mark(c,&mark)&&!c->durability_lost&&c->pending_mark.sequence==9&&c->detached_mark.sequence==7);drop(&mark);
        } else {
            struct result retry={0};replacement.hold_through=0;replacement.through_status=0;
            assert(!stqr_connection_sync_async(c,completed,&retry));
            for(unsigned i=0;i<8&&!retry.called;i++)assert(stqr_poll(c,0)>=0);
            assert(retry.called==1&&!retry.error&&!c->pending_mark.sequence&&!c->detached_mark.sequence);
        }
    } else assert(!fence.error&&!c->pending_mark.sequence&&!c->detached_mark.sequence&&c->synced_mark.sequence==8);
    stqr_close(c);
}
static void recovered_prefix_preserves_later_writes(void) {
    struct stqr_socket old={0},replacement={.sequence=8,.hold_through=1};
    struct sq_channel *owner=sq_alloc(sizeof(*owner));stqr_client *c=sq_alloc(sizeof(*c));
    struct result fence={0},later={0},next={0};stqr_options options={.accepted=1};stqr_object_id object={{7}};
    assert(c&&owner);c->bucket.bytes[0]=1;c->channels=owner;c->channel_count=1;
    owner->socket=&old;owner->capabilities=STQR_CAP_DURABILITY|STQR_CAP_CONNECTION_SYNC;
    load_channel(c,owner);c->pending_mark.boot.bytes[0]=1;c->pending_mark.sequence=7;
    broken(c);c->socket=&replacement;save_channel(c);
    assert(!stqr_connection_sync_async(c,completed,&fence));
    assert(stqr_poll(c,0)>0&&!fence.called);
    options.request_id.bytes[0]=7;
    assert(!stqr_cas_async(c,object,1,0,"old!",4,"new!",4,&options,completed,&later));
    for(unsigned i=0;i<8&&!later.called;i++)assert(stqr_poll(c,0)>=0);
    assert(later.called==1&&!later.error&&c->pending_mark.sequence==9);
    release_held(&replacement);
    for(unsigned i=0;i<8&&!fence.called;i++)assert(stqr_poll(c,0)>=0);
    assert(fence.called==1&&!fence.error&&!c->detached_mark.sequence&&c->pending_mark.sequence==9);
    replacement.hold_through=0;
    assert(!stqr_connection_sync_async(c,completed,&next));
    for(unsigned i=0;i<8&&!next.called;i++)assert(stqr_poll(c,0)>=0);
    assert(next.called==1&&!next.error&&!c->pending_mark.sequence&&replacement.calls[0x119]==1);
    stqr_close(c);
}
static void recovery_joins_independent_owners(void) {
    struct stqr_socket old={0},a={.sequence=8,.hold_through=1},b={.boot=2};
    struct sq_channel *left=sq_alloc(sizeof(*left)),*right=sq_alloc(sizeof(*right));
    stqr_client *c=sq_alloc(sizeof(*c));struct result write={0},fence={0};
    stqr_options options={.accepted=1};stqr_object_id object={{7}};
    assert(c&&left&&right);c->bucket.bytes[0]=1;c->channels=left;left->next=right;c->channel_count=2;
    left->socket=&old;right->socket=&b;left->capabilities=right->capabilities=STQR_CAP_DURABILITY|STQR_CAP_CONNECTION_SYNC;
    strcpy(left->authority,"owner-a:80");strcpy(right->authority,"owner-b:80");load_channel(c,left);
    c->pending_mark.boot.bytes[0]=1;c->pending_mark.sequence=7;
    broken(c);c->socket=&a;save_channel(c);load_channel(c,right);
    options.request_id.bytes[0]=7;
    assert(!stqr_cas_async(c,object,1,0,"old!",4,"new!",4,&options,completed,&write));
    for(unsigned i=0;i<8&&!write.called;i++)assert(stqr_poll(c,0)>=0);
    assert(write.called==1&&!write.error);
    assert(!stqr_connection_sync_async(c,completed,&fence));
    for(unsigned i=0;i<8;i++){int n=stqr_poll(c,0);assert(n>=0);if(!n)break;}
    assert(!fence.called&&left->detached.sequence==7&&!left->pending.sequence&&!right->pending.sequence);
    assert(a.calls[0x119]==1&&a.calls[0x122]==1&&!b.calls[0x119]&&b.calls[0x122]==1);
    release_held(&a);
    for(unsigned i=0;i<8&&!fence.called;i++)assert(stqr_poll(c,0)>=0);
    assert(fence.called==1&&!fence.error&&!left->detached.sequence&&!left->pending.sequence&&!right->pending.sequence);
    stqr_close(c);
}
/* A later explicit fence need not await an older fence's response, but it
 * must obtain its OWN old-prefix proof. Both failures remain observable. */
static void overlapping_recovery_fences(int second_failure) {
    struct stqr_socket old={0},socket={.sequence=8,.hold_through=1,.through_status=503};
    struct sq_channel *owner=sq_alloc(sizeof(*owner));stqr_client *c=sq_alloc(sizeof(*c));
    struct result first={0},second={0};
    assert(c&&owner);c->bucket.bytes[0]=1;c->channels=owner;c->channel_count=1;
    owner->socket=&old;owner->capabilities=STQR_CAP_DURABILITY|STQR_CAP_CONNECTION_SYNC;
    load_channel(c,owner);c->pending_mark.boot.bytes[0]=1;c->pending_mark.sequence=7;
    broken(c);c->socket=&socket;save_channel(c);
    assert(!stqr_connection_sync_async(c,completed,&first));
    socket.hold_through=0;socket.through_status=second_failure;
    assert(!stqr_connection_sync_async(c,completed,&second));
    assert(socket.calls[0x119]==2&&socket.calls[0x122]==2);
    for(unsigned i=0;i<8&&!second.called;i++)assert(stqr_poll(c,0)>=0);
    assert(!first.called&&second.called==1&&second.error==(second_failure?status_errno(second_failure):0));
    if(second_failure)assert(c->detached_mark.sequence==7&&!c->pending_mark.sequence);
    else assert(!c->detached_mark.sequence&&!c->pending_mark.sequence&&c->synced_mark.sequence==8);
    release_held(&socket);
    for(unsigned i=0;i<8&&!first.called;i++)assert(stqr_poll(c,0)>=0);
    assert(first.called==1&&first.error==status_errno(503)&&!c->durability_lost);
    if(second_failure)assert(c->detached_mark.sequence==7&&!c->pending_mark.sequence);
    else assert(!c->detached_mark.sequence&&!c->pending_mark.sequence&&c->synced_mark.sequence==8);
    stqr_close(c);
}
/* A known ACK does not become an unknown mutation merely because ordinary
 * reads or accepted writes arrive from the replacement server before Sync. */
static void new_boot_activity_preserves_known_prefixes(unsigned read_tag,int through_first,int restarts) {
    struct stqr_socket sockets[3]={0};
    struct sq_channel *owner=sq_alloc(sizeof(*owner));stqr_client *c=sq_alloc(sizeof(*c));
    stqr_object_id object={{7}};stqr_options options={.accepted=1};
    assert(c&&owner);c->bucket.bytes[0]=1;c->channels=c->active=owner;c->channel_count=1;
    owner->socket=&sockets[0];owner->capabilities=STQR_CAP_DURABILITY|STQR_CAP_CONNECTION_SYNC;
    load_channel(c,owner);c->pending_mark.boot.bytes[0]=1;c->pending_mark.sequence=7;
    for(int boot=2;boot<=restarts+1;boot++){
        struct result get={0},write={0};struct stqr_socket *socket=&sockets[boot-1];
        broken(c);assert(!c->durability_lost&&!c->pending_mark.sequence);
        socket->boot=(unsigned)boot;socket->read_mark_tag=read_tag;c->socket=socket;save_channel(c);
        assert(!stqr_get_async(c,object,completed,&get));
        for(unsigned n=0;n<8&&!get.called;n++)assert(stqr_poll(c,0)>=0);
        assert(get.called==1&&!get.error&&!c->durability_lost);
        options.request_id.bytes[0]=(stqr_u8)boot;
        assert(!stqr_cas_async(c,object,1,0,"old!",4,"new!",4,&options,completed,&write));
        for(unsigned n=0;n<8&&!write.called;n++)assert(stqr_poll(c,0)>=0);
        assert(write.called==1&&!write.error&&!c->durability_lost&&c->pending_mark.boot.bytes[0]==boot);
        assert(!socket->calls[0x119]&&!socket->calls[0x122]);
    }
    stqr_commit_mark scalar;assert(stqr_pending_mark(c,&scalar)==-EOPNOTSUPP&&!scalar.sequence);
    stqr_fence *captured=NULL;assert(!stqr_fence_capture(c,&captured));
    assert(stqr_fence_count(captured)==(unsigned)restarts+1);stqr_fence_close(captured);
    struct stqr_socket *current_socket=&sockets[restarts];current_socket->hold_through=!through_first;
    struct result fence={0};assert(!stqr_connection_sync_async(c,completed,&fence));
    assert(current_socket->calls[0x119]==(unsigned)restarts&&current_socket->calls[0x122]==1);
    if(!through_first){
        for(unsigned n=0;n<8;n++)assert(stqr_poll(c,0)>=0);
        assert(!fence.called&&c->detached_mark.sequence&&!c->pending_mark.sequence&&!c->durability_lost);
        release_held(current_socket);
    }
    for(unsigned n=0;n<16&&!fence.called;n++)assert(stqr_poll(c,0)>=0);
    assert(fence.called==1&&!fence.error&&!c->durability_lost&&!c->pending_mark.sequence&&!c->detached_mark.sequence&&!c->detached_extra);
    assert(current_socket->through_boots&(1U<<1));
    if(restarts==2)assert(current_socket->through_boots&(1U<<2));
    stqr_close(c);
}
static void known_prefix_bound_fails_closed(void) {
    stqr_client c={0};struct sq_channel owner={0};struct buf mark={0};stqr_u8 boot[16]={1};
    c.active=&owner;c.capabilities=STQR_CAP_CONNECTION_SYNC|STQR_CAP_DURABILITY;
    for(unsigned n=1;n<=SQ_PREFIX_LIMIT+2;n++){
        boot[0]=(stqr_u8)n;put(&mark,boot,16);number(&mark,1,8);assert(!observe_mark(&c,&mark));drop(&mark);
    }
    assert(c.durability_lost&&c.detached_count==SQ_PREFIX_LIMIT-1);
    struct result fence={0};assert(stqr_connection_sync_async(&c,completed,&fence)==-ESTALE);
    prefix_drop(c.detached_extra);
}
static void unknown_mutation_stays_uncertain(int fire) {
    struct stqr_socket socket={.hold=1};stqr_client *c=sq_alloc(sizeof(*c));
    struct result result={0},fence={0};stqr_options options={.accepted=1};stqr_object_id object={{7}};
    assert(c);c->socket=&socket;c->bucket.bytes[0]=1;c->capabilities=STQR_CAP_DURABILITY|STQR_CAP_CONNECTION_SYNC;
    options.request_id.bytes[0]=7;
    if(fire) {
        /* Suppress the synthetic response; fire-and-forget has no receipt. */
        assert(!stqr_put_async(c,object,"new!",4,&options));
    } else assert(!stqr_cas_async(c,object,1,0,"old!",4,"new!",4,&options,completed,&result));
    broken(c);
    assert(c->durability_lost&&(!fire?result.called==1&&result.error==-EINPROGRESS:!result.called));
    assert(stqr_connection_sync_async(c,completed,&fence)==-ESTALE&&!fence.called);
    assert(!socket.calls[0x119]&&!socket.calls[0x122]);
    stqr_close(c);
}
static void close_cancels_deferred_fence(int reconnect) {
    struct stqr_socket socket={.hold=1};stqr_client *c=sq_alloc(sizeof(*c));
    struct result result={0},fence={0};stqr_options options={.accepted=1};stqr_object_id object={{7}};
    assert(c);c->socket=&socket;c->bucket.bytes[0]=1;c->capabilities=STQR_CAP_DURABILITY|STQR_CAP_CONNECTION_SYNC;options.request_id.bytes[0]=7;
    assert(!stqr_cas_async(c,object,1,0,"old!",4,"new!",4,&options,completed,&result));
    assert(!stqr_connection_sync_async(c,completed,&fence));
    assert(!fence.called);
    unsigned fences=socket.calls[0x122];
    if(reconnect)assert(stqr_reconnect(c)==-EOPNOTSUPP);
    else stqr_close(c);
    assert(result.called==1&&result.error==-EINPROGRESS);
    assert(fence.called==1&&fence.error==-ECONNRESET);
    assert(socket.closed&&socket.calls[0x122]==fences);
    if(reconnect){stqr_close(c);assert(fence.called==1&&result.called==1);}
}
static void clean_eviction_preserves_deferred_fence(void) {
    struct stqr_socket sockets[SQ_CHANNEL_LIMIT]={0};struct sq_channel *owner[SQ_CHANNEL_LIMIT];
    stqr_client *c=sq_alloc(sizeof(*c));struct result result={0},fence={0};
    stqr_options options={.accepted=1};stqr_object_id object={{7}};
    assert(c);c->bucket.bytes[0]=1;
    for(unsigned i=0;i<SQ_CHANNEL_LIMIT;i++) {
        owner[i]=sq_alloc(sizeof(*owner[i]));assert(owner[i]);
        owner[i]->socket=&sockets[i];owner[i]->capabilities=STQR_CAP_DURABILITY|STQR_CAP_CONNECTION_SYNC;
        snprintf(owner[i]->authority,sizeof(owner[i]->authority),"clean-%u:80",i);
        owner[i]->next=c->channels;c->channels=owner[i];c->channel_count++;
    }
    load_channel(c,owner[0]);sockets[0].hold=1;options.request_id.bytes[0]=7;
    assert(!stqr_cas_async(c,object,1,0,"old!",4,"new!",4,&options,completed,&result));
    assert(!stqr_connection_sync_async(c,completed,&fence));
    assert(select_endpoint(c,"http://one-more-owner:80")==-EOPNOTSUPP);
    assert(!fence.called&&!result.called);
    release_held(&sockets[0]);
    for(unsigned i=0;i<32&&!fence.called;i++)assert(stqr_poll(c,0)>=0);
    assert(result.called==1&&!result.error && fence.called==1&&!fence.error);
    stqr_close(c);
}
static void overlapping_legacy_fences(void) {
    struct stqr_socket socket={0};stqr_client *c=sq_alloc(sizeof(*c));
    struct result first={0},later={0},one={0},two={0};
    stqr_options options={.accepted=1};stqr_object_id object={{7}};
    assert(c);c->socket=&socket;c->bucket.bytes[0]=1;c->capabilities=STQR_CAP_DURABILITY;options.request_id.bytes[0]=7;
    assert(!stqr_cas_async(c,object,1,0,"old!",4,"new!",4,&options,completed,&first));
    assert(!stqr_connection_sync_async(c,completed,&one));
    options.request_id.bytes[0]=8;object.bytes[0]=8;
    assert(!stqr_cas_async(c,object,1,0,"old!",4,"new!",4,&options,completed,&later));
    assert(!stqr_connection_sync_async(c,completed,&two));
    for(unsigned i=0;i<32&&(!one.called||!two.called);i++){int e=stqr_poll(c,0);if(e<0)break;}
    assert(first.called==1&&!first.error&&later.called==1&&!later.error);
    assert(one.called==1&&!one.error&&two.called==1&&!two.error);
    stqr_close(c);
}
/* The kernel schedules one receive worker per socket-readiness notification.
 * That worker drains while poll reports progress. A control frame and its
 * following reply can arrive in the SAME readiness event, with no later edge
 * to wake a caller whose completion has not yet been dispatched. */
static void control_before_cas_reply(unsigned opcode) {
    struct stqr_socket socket={0};stqr_client *c=sq_alloc(sizeof(*c));
    struct result result={0};stqr_options options={.accepted=1};stqr_object_id object={{7}};
    const stqr_u8 control[2]={(stqr_u8)(0x80|opcode),0};
    assert(c);c->socket=&socket;c->bucket.bytes[0]=1;
    c->capabilities=STQR_CAP_DURABILITY|STQR_CAP_CONNECTION_SYNC;
    options.request_id.bytes[0]=7;
    put(&socket.replies,control,sizeof(control));
    assert(!stqr_cas_async(c,object,1,0,"old!",4,"new!",4,&options,completed,&result));
    unsigned progress=0;int n;
    while((n=stqr_poll(c,0))>0){assert(++progress<=2);}
    assert(!n && progress==2);
    assert(result.called==1 && !result.error && result.status==200);
    assert(!stqr_async_pending(c) && socket.replies.pos==socket.replies.n);
    assert(socket.pongs==(opcode==9));
    stqr_close(c);
}
static void control_without_reply(unsigned opcode,int expected) {
    struct stqr_socket socket={0};stqr_client *c=sq_alloc(sizeof(*c));
    const stqr_u8 control[2]={(stqr_u8)opcode,0};
    assert(c);c->socket=&socket;
    put(&socket.replies,control,sizeof(control));
    assert(stqr_poll(c,0)==expected);
    if(expected>0) assert(!stqr_poll(c,0));
    stqr_close(c);
}
static void discarded_coverage(void *arg,const stqr_update *update) {
 unsigned *lost=arg;assert(!update);(*lost)++;
}
static void discard_has_no_pending_or_fence(void) {
 struct stqr_socket socket={0};stqr_client *c=sq_alloc(sizeof(*c));unsigned lost=0;
 assert(c);c->socket=&socket;
 assert(!stqr_unsubscribe_discard(c,(stqr_id){{1}}) && !socket.calls[0x111]);
 c->capabilities=STQR_CAP_SUBSCRIPTIONS;assert(!ensure_channel(c));
 stqr_set_update_handler(c,discarded_coverage,&lost);
 for(unsigned i=0;i<10000;i++) {
  stqr_id sid={{0}};memcpy(sid.bytes,&i,sizeof(i));sid.bytes[15]=1;
  struct sq_binding *binding=sq_alloc(sizeof(*binding));assert(binding);
  binding->id=sid;binding->channel=c->active;unsigned slot=binding_bucket(sid);
  binding->next=c->bindings[slot];c->bindings[slot]=binding;
  assert(!stqr_unsubscribe_discard(c,sid));
  assert(!*binding_slot(c,sid) && !stqr_async_pending(c));
 }
 assert(socket.calls[0x111]==10000 && !socket.replies.n && !socket.held.n && !lost);
 assert(!socket.calls[0x122] && !socket.calls[0x119]);
 stqr_id sid={{1}};struct sq_binding *binding=sq_alloc(sizeof(*binding));assert(binding);
 binding->id=sid;binding->channel=c->active;c->bindings[binding_bucket(sid)]=binding;
 socket.fail_send=1;assert(stqr_unsubscribe_discard(c,sid)==-EIO);
 assert(!*binding_slot(c,sid) && !c->socket && socket.closed && lost==1);
 assert(!stqr_async_pending(c));stqr_close(c);
 puts("C discarded subscription retirement: 10000no-ACK/no-pending events; failed send loses coverage");
}
static struct sq_binding *add_test_binding(stqr_client *c,struct sq_channel *owner,unsigned n) {
 struct sq_binding *b=sq_alloc(sizeof(*b));assert(b);memcpy(b->id.bytes,&n,sizeof(n));b->id.bytes[15]=1;b->channel=owner;
 unsigned slot=binding_bucket(b->id);b->next=c->bindings[slot];c->bindings[slot]=b;return b;
}
static void count_retiring_updates(void *arg,const stqr_update *u) {unsigned *count=arg;if(u)(*count)++;}
static void inject_retiring_update(stqr_client *c,stqr_id sid) {
 struct buf body={0};
 put(&body,sid.bytes,16);number(&body,1,8);number(&body,0,4);number(&body,1,4);number(&body,STQR_UPDATE_REPLACE,1);
 number(&body,0,8);number(&body,4,8);number(&body,0,1);number(&body,4,8);blob(&body,"late",4);
 assert(!dispatch_update(c,0x112,&body));drop(&body);
}
/* A one-shot INVALIDATE can already be in the owner's send queue when the
 * client sends no-reply UNSUB. Retiring that SID must not poison an unrelated
 * accepted CAS, including when both frames arrive in one readiness sweep. */
static void late_invalidation_after_discard(unsigned invalid) {
 struct stqr_socket socket={.hold=1};stqr_client *c=sq_alloc(sizeof(*c));
 struct sq_channel *owner=sq_alloc(sizeof(*owner));struct result first={0},later={0},fence={0};
 unsigned lost=0;assert(c&&owner);
 c->bucket.bytes[0]=1;c->channels=owner;c->channel_count=1;owner->socket=&socket;
 owner->capabilities=STQR_CAP_DURABILITY|STQR_CAP_CONNECTION_SYNC|STQR_CAP_SUBSCRIPTIONS;
 load_channel(c,owner);stqr_set_update_handler(c,discarded_coverage,&lost);
 stqr_options options={.accepted=1};options.request_id.bytes[0]=91;
 stqr_object_id object={{7}};
 assert(!stqr_cas_async(c,object,1,0,"old!",4,"new!",4,&options,completed,&first));
 assert(socket.held.n&&!first.called&&stqr_async_pending(c)==1);
 struct sq_binding *binding=add_test_binding(c,owner,55);binding->invalidate=1;
 stqr_id sid=binding->id;
 assert(!stqr_unsubscribe_discard(c,sid));
 assert(!*binding_slot(c,sid)&&!c->retiring&&socket.calls[0x111]==1);
 assert(!socket.closed&&!any_lost(c)&&!first.called);
 if(invalid==1)binding=add_test_binding(c,owner,55); /* Known ordinary SUB: wrong class. */
 if(invalid==5)memset(&sid,0,sizeof(sid));
 struct buf body={0},message={0};stqr_u8 push_id[16]={0};
 put(&body,sid.bytes,16);number(&body,invalid==8?0:1,8);
 number(&body,invalid==3?1:0,4);number(&body,invalid==3?2:invalid==7?0:1,4);
 number(&body,STQR_UPDATE_INVALIDATED,1);number(&body,0,8);number(&body,0,8);
 number(&body,0,1);number(&body,invalid==2?1:0,8);
 blob(&body,invalid==2?"x":NULL,invalid==2?1:0);
 if(invalid==4)body.n--; /* Truncated payload-length prefix. */
 if(invalid==6)number(&body,0,1); /* Trailing bytes are still malformed. */
 number(&message,1,1);number(&message,3,1);number(&message,0x112,2);put(&message,push_id,16);
 put(&message,body.p,body.n);
 assert(message.n<126);stqr_u8 frame[2]={0x82,(stqr_u8)message.n};
 put(&socket.replies,frame,sizeof(frame));put(&socket.replies,message.p,message.n);
 drop(&body);drop(&message);
 int progress=stqr_poll(c,0);
 if(!invalid) {
  assert(progress>0&&"late INVALIDATE must preserve healthy concurrent CAS");
  assert(c->socket==&socket&&!socket.closed&&!lost&&!any_lost(c));
  assert(!first.called&&stqr_async_pending(c)==1);
  options.request_id.bytes[0]=92;object.bytes[0]=8;
  assert(!stqr_cas_async(c,object,1,0,"old!",4,"new!",4,&options,completed,&later));
  release_held(&socket);
  for(unsigned i=0;i<4&&(!first.called||!later.called);i++)assert(stqr_poll(c,0)>0);
  assert(first.called==1&&!first.error&&first.status==200);
  assert(later.called==1&&!later.error&&later.status==200);
  assert(!stqr_async_pending(c)&&!any_lost(c)&&!lost&&!socket.closed);
  assert(!*binding_slot(c,sid)&&!socket.calls[0x122]&&!socket.calls[0x119]);
 } else {
  assert(progress==-EPROTO&&socket.closed&&lost==1);
  assert(first.called==1&&first.error==-EINPROGRESS&&any_lost(c));
  assert(stqr_connection_sync_async(c,completed,&fence)==-ESTALE);
 }
 stqr_close(c);
 printf("C late INVALIDATE after no-reply UNSUB: invalid=%u valid_push_preserves_concurrent_CAS=%u\n",invalid,!invalid);
}
static void discard_no_send_preserves_other_write(int no_send) {
 struct stqr_socket socket={0};stqr_client *c=sq_alloc(sizeof(*c));struct sq_channel *owner=sq_alloc(sizeof(*owner));struct result write={0},fence={0};
 assert(c&&owner);c->bucket.bytes[0]=1;c->channels=owner;c->channel_count=1;owner->socket=&socket;
 owner->capabilities=STQR_CAP_DURABILITY|STQR_CAP_CONNECTION_SYNC|STQR_CAP_SUBSCRIPTIONS;load_channel(c,owner);
 stqr_options o={.accepted=1};o.request_id.bytes[0]=99;stqr_object_id object={{7}};
 assert(!stqr_cas_async(c,object,1,0,"old!",4,"new!",4,&o,completed,&write));
 struct sq_binding *b=add_test_binding(c,owner,55);stqr_id sid=b->id;socket.send_error=no_send?SQ_SEND_NOT_SUBMITTED:-EINTR;
 assert(stqr_unsubscribe_discard(c,sid)==-EINTR);
 if(no_send){
  assert(c->socket==&socket&&!socket.closed&&!any_lost(c)&&c->async_count==1&&!write.called);
  assert(*binding_slot(c,sid)==b&&b->retire_prev&&c->retiring==b&&!socket.calls[0x111]);
  for(unsigned i=0;i<8;i++)assert(stqr_unsubscribe_discard(c,sid)==-EINTR);
  assert(c->retiring==b&&!b->retire_next);
  unsigned late=0;stqr_set_update_handler(c,count_retiring_updates,&late);inject_retiring_update(c,sid);
  assert(!late&&!socket.calls[0x114]&&!socket.closed);stqr_set_update_handler(c,NULL,NULL);
  // A normal result still completes while pending retirement is definitely unsent.
  assert(stqr_poll(c,0)>0&&write.called==1&&!write.error&&!any_lost(c));
  assert(c->retiring==b&&!socket.closed);
  for(unsigned i=0;i<16;i++)assert(stqr_poll(c,0)==0);
  socket.send_error=0;assert(stqr_poll(c,0)>=0);
  assert(!c->retiring&&!*binding_slot(c,sid)&&socket.calls[0x111]==1);
  assert(!stqr_connection_sync_async(c,completed,&fence));
  for(unsigned i=0;i<8&&!fence.called;i++)assert(stqr_poll(c,0)>=0);
  assert(fence.called&&!fence.error&&!any_lost(c)&&!c->async_count);
 }else{
  assert(socket.closed&&any_lost(c)&&!c->retiring&&!*binding_slot(c,sid));
  assert(write.called&&write.error==-EINPROGRESS&&stqr_connection_sync_async(c,completed,&fence)==-ESTALE);
 }
 stqr_close(c);printf("C UNSUB sendDisposition=%s preserves_other_accepted_write=%d\n",no_send?"not-submitted":"unknown",no_send);
}
static void retirement_drains_before_fresh_subscribe(void) {
 struct stqr_socket socket={0};stqr_client *c=sq_alloc(sizeof(*c));assert(c);c->socket=&socket;c->bucket.bytes[0]=1;c->capabilities=STQR_CAP_SUBSCRIPTIONS;assert(!ensure_channel(c));
 socket.send_error=SQ_SEND_NOT_SUBMITTED;
 for(unsigned i=1;i<=128;i++){struct sq_binding*b=add_test_binding(c,c->active,i);assert(stqr_unsubscribe_discard(c,b->id)==-EINTR);}
 unsigned count=0;for(struct sq_binding*b=c->retiring;b;b=b->retire_next)count++;
 assert(count==128&&!socket.closed&&!socket.calls[0x111]);
 reject_allocation=1;assert(stqr_unsubscribe_discard(c,c->retiring->id)==-ENOMEM);reject_allocation=0;
 assert(!socket.closed&&!any_lost(c));
 socket.send_error=0;socket.expect_retired_before_subscribe=128;
 struct result fresh={0};stqr_u64 cursor=0;stqr_id sid={{88}};
 assert(!stqr_subscribe_async(c,(stqr_object_id){{7}},sid,&cursor,completed,&fresh));
 assert(!c->retiring&&socket.calls[0x111]==128&&socket.calls[0x110]==1);
 while(!fresh.called)assert(stqr_poll(c,0)>0);
 assert(!fresh.error&&cursor==1&&*binding_slot(c,sid));
 assert(!socket.calls[0x122]&&!socket.calls[0x119]);stqr_close(c);
 assert(!socket.calls[0x122]&&!socket.calls[0x119]);
 puts("C UNSUB pending128 retire before fresh SUB; local allocation failure and close never fence");
}
static void retirement_owner_teardown_and_reuse(void) {
 struct stqr_socket sockets[SQ_CHANNEL_LIMIT];memset(sockets,0,sizeof(sockets));stqr_client *c=sq_alloc(sizeof(*c));assert(c);struct sq_channel*owners[SQ_CHANNEL_LIMIT];
 for(unsigned i=0;i<SQ_CHANNEL_LIMIT;i++){owners[i]=sq_alloc(sizeof(*owners[i]));assert(owners[i]);owners[i]->socket=&sockets[i];owners[i]->capabilities=STQR_CAP_SUBSCRIPTIONS;snprintf(owners[i]->authority,sizeof(owners[i]->authority),"retire-%u:80",i);owners[i]->next=c->channels;c->channels=owners[i];c->channel_count++;}
 load_channel(c,owners[0]);c->capabilities=0; /* Current owner is an older peer without subscriptions. */
 struct sq_binding*b=add_test_binding(c,owners[1],77);stqr_id sid=b->id;sockets[1].send_error=SQ_SEND_NOT_SUBMITTED;
 assert(stqr_unsubscribe_discard(c,sid)==-EINTR&&c->active==owners[0]&&c->retiring);
 sockets[1].send_error=0;assert(!stqr_unsubscribe_discard(c,sid));
 assert(c->active==owners[0]&&!c->capabilities&&!c->retiring&&sockets[1].calls[0x111]==1);
 b=add_test_binding(c,owners[1],79);sid=b->id;sockets[1].send_error=SQ_SEND_NOT_SUBMITTED;
 assert(stqr_unsubscribe_discard(c,sid)==-EINTR&&c->retiring);
 // Candidate with the oldest use is the queued owner. Eviction is actual
 // connection teardown and must remove both indexes before reusing its slot.
 for(unsigned i=2;i<SQ_CHANNEL_LIMIT;i++)owners[i]->used=100;
 owners[1]->used=0;
 assert(select_endpoint(c,"http://new-retire-owner:80")==-EOPNOTSUPP);
 assert(!c->retiring&&!*binding_slot(c,sid)&&sockets[1].closed&&!any_lost(c));
 load_channel(c,owners[0]);c->capabilities=STQR_CAP_SUBSCRIPTIONS;b=add_test_binding(c,owners[0],78);sockets[0].send_error=SQ_SEND_NOT_SUBMITTED;
 assert(stqr_unsubscribe_discard(c,b->id)==-EINTR&&c->retiring);stqr_close(c);
 for(unsigned i=0;i<SQ_CHANNEL_LIMIT;i++)assert(!sockets[i].calls[0x122]&&!sockets[i].calls[0x119]);
 puts("C UNSUB owner eviction/reuse and close unlink pending ownership without Sync");
}
static void retirement_mixed_owner_middle_unlink(void) {
 struct stqr_socket sockets[3];memset(sockets,0,sizeof(sockets));struct sq_channel *owners[3];
 stqr_client *c=sq_alloc(sizeof(*c));stqr_id ids[3];assert(c);
 for(unsigned i=0;i<3;i++){
  owners[i]=sq_alloc(sizeof(*owners[i]));assert(owners[i]);owners[i]->socket=&sockets[i];
  owners[i]->capabilities=STQR_CAP_SUBSCRIPTIONS|STQR_CAP_DURABILITY|STQR_CAP_CONNECTION_SYNC;
  owners[i]->pending.boot.bytes[0]=(stqr_u8)(i+1);owners[i]->pending.sequence=11*(i+1);owners[i]->next=c->channels;c->channels=owners[i];c->channel_count++;
  sockets[i].send_error=SQ_SEND_NOT_SUBMITTED;
 }
 load_channel(c,owners[0]);
 for(unsigned i=0;i<3;i++){
  struct sq_binding *b=add_test_binding(c,owners[i],100+i);ids[i]=b->id;
  assert(stqr_unsubscribe_discard(c,ids[i])==-EINTR&&c->active==owners[0]);
 }
 assert(c->retiring&&c->retiring->retire_next&&c->retiring->retire_next->retire_next);
 // Real teardown removes the middle pending owner without unlinking either
 // neighbour's hash/list identity or restoring the wrong active channel.
 load_channel(c,owners[1]);broken(c);load_channel(c,owners[0]);
 assert(sockets[1].closed&&!*binding_slot(c,ids[1])&&c->retiring->retire_next&&!c->retiring->retire_next->retire_next);
 sockets[0].send_error=sockets[2].send_error=0;
 assert(stqr_poll(c,0)>=0&&c->active==owners[0]&&!c->retiring&&!any_lost(c));
 for(unsigned i=0;i<3;i++)assert(!*binding_slot(c,ids[i])&&sockets[i].calls[0x111]==(i==1?0U:1U));
 assert(c->pending_mark.sequence==11&&owners[0]->pending.sequence==11&&owners[2]->pending.sequence==33);
 assert(owners[1]->detached.sequence==22&&!owners[1]->pending.sequence);
 stqr_close(c);
 for(unsigned i=0;i<3;i++)assert(!sockets[i].calls[0x122]&&!sockets[i].calls[0x119]);
 puts("C UNSUB mixed-owner middle teardown preserves both pending neighbours and active owner");
}
/* Fatal cancellation before the transport worker is dispatched must not make
 * unrelated accepted or in-flight operations permanently uncertain. A generic
 * EINTR cannot prove zero bytes, so that separate case stays conservative. */
static void rejected_before_transport(int synchronous, int send_error) {
    struct stqr_socket socket={0};stqr_client *c=sq_alloc(sizeof(*c));
    struct sq_channel *owner=sq_alloc(sizeof(*owner));struct result first={0},second={0};
    stqr_options options={.accepted=1};stqr_object_id object={{7}};
    assert(c&&owner);c->bucket.bytes[0]=1;c->channels=owner;c->channel_count=1;
    owner->socket=&socket;owner->capabilities=STQR_CAP_DURABILITY|STQR_CAP_CONNECTION_SYNC;
    load_channel(c,owner);options.request_id.bytes[0]=21;
    assert(!stqr_cas_async(c,object,1,0,"old!",4,"new!",4,&options,completed,&first));
    assert(c->async_count==1&&socket.calls[0x118]==1);
    socket.send_error=send_error;options.request_id.bytes[0]=22;
    int error;
    if(synchronous) {
        struct buf body={0},result={0};stqr_id id={{22}};stqr_u8 zeroes[80]={0};put(&body,zeroes,sizeof(zeroes));
        error=request(c,0x102,&body,id,1,&result,NULL);drop(&body);drop(&result);
    } else error=stqr_cas_async(c,object,1,0,"old!",4,"next",4,&options,completed,&second);
    assert(error==(send_error==SQ_SEND_NOT_SUBMITTED?-EINTR:-EINPROGRESS));
    assert(socket.calls[0x118]==1&&!second.called);
    if(send_error==SQ_SEND_NOT_SUBMITTED) {
        assert(c->socket==&socket&&!socket.closed&&!c->durability_lost&&!owner->lost);
        assert(c->async_count==1&&!first.called);
        socket.send_error=0;
        assert(stqr_poll(c,0)>0&&first.called==1&&!first.error);
        stqr_space space;assert(!stqr_bucket_space(c,&space));
        void *data=NULL;size_t size=0;stqr_info info;
        assert(!stqr_get(c,object,&data,&size,&info));
        assert(size==4&&!memcmp(data,"new!",4));stqr_free(data);
        struct result fence={0};assert(!stqr_connection_sync_async(c,completed,&fence));
        for(unsigned i=0;i<8&&!fence.called;i++)assert(stqr_poll(c,0)>=0);
        assert(fence.called&&!fence.error);
        assert(!c->durability_lost&&!owner->lost&&!c->async_count);
    } else assert(c->durability_lost);
    stqr_close(c);
}
static void rejected_later_stream_frame(unsigned fail_call) {
    struct stqr_socket socket={.send_error=SQ_SEND_NOT_SUBMITTED,.fail_call=(int)fail_call};
    stqr_client *c=sq_alloc(sizeof(*c));struct sq_channel *owner=sq_alloc(sizeof(*owner));
    struct buf body={0},result={0};stqr_id id={{25}};stqr_u8 zeroes[80]={0};
    assert(c&&owner);c->channels=owner;c->channel_count=1;c->bucket.bytes[0]=1;
    owner->socket=&socket;owner->capabilities=STQR_CAP_DURABILITY|STQR_CAP_ACCEPTED_STREAMS;
    load_channel(c,owner);put(&body,zeroes,sizeof(zeroes));
    static const char payload[SQ_CHUNK+1]={0};
    assert(request_payload(c,0x102,&body,id,2,&result,NULL,payload,sizeof(payload))==-EINPROGRESS);
    assert(c->durability_lost&&socket.closed&&socket.sends==fail_call);
    drop(&body);drop(&result);stqr_close(c);
}
static void allocation_before_transport(void) {
    struct stqr_socket socket={0};stqr_client c={0};struct sq_channel owner={0};
    struct sq_async pending={0};struct buf body={0},result={0};stqr_id id={{23}};
    c.socket=&socket;c.active=&owner;owner.socket=&socket;
    pending.mutation=1;pending.id=id;pending.op=0x102;
    stqr_u8 zeroes[80]={0};put(&pending.body,zeroes,sizeof(zeroes));put(&body,zeroes,sizeof(zeroes));
    reject_allocation=1;
    assert(async_send(&c,&pending)==-ENOMEM);
    assert(request(&c,0x102,&body,id,1,&result,NULL)==-ENOMEM);
    reject_allocation=0;
    assert(!c.durability_lost&&!owner.lost&&!socket.closed&&!socket.calls[0x102]);
    drop(&pending.body);drop(&body);drop(&result);
}
static void rejected_handshake(void) {
    struct stqr_socket socket={.send_error=SQ_SEND_NOT_SUBMITTED};stqr_client c={0};
    c.socket=&socket;c.authorization="user:password";c.bucket.bytes[0]=1;
    /* This socket-only fixture has no HTTP challenge peer. Authentication
     * must fail before any WebSocket bytes or credentials are submitted. */
    assert(handshake(&c)==-EOPNOTSUPP&&!c.durability_lost&&!socket.closed&&!socket.sends);
}
static stqr_client *space_client(struct stqr_socket *socket) {
 stqr_client *c=sq_alloc(sizeof(*c));assert(c);c->socket=socket;c->bucket.bytes[0]=1;
 c->capabilities=STQR_CAP_DURABILITY|STQR_CAP_CONNECTION_SYNC;return c;
}
static void space_wait_does_not_hold_other_results(void) {
 struct stqr_socket socket={.hold_space=1};stqr_client *c=space_client(&socket);
 struct result capacity={0},read={0},write={0};stqr_space space={.total=99};
 stqr_object_id object={{7}};stqr_options options={.accepted=1};options.request_id.bytes[0]=1;
 assert(!stqr_bucket_space_async(c,&space,completed,&capacity));
 assert(!capacity.called && space.total==99 && stqr_async_pending(c)==1);
 assert(!stqr_get_async(c,object,completed,&read));
 assert(!stqr_cas_async(c,object,1,0,"old!",4,"new!",4,&options,completed,&write));
 while(!read.called || !write.called)assert(stqr_poll(c,0)>0);
 assert(!capacity.called && !read.error && !write.error && space.total==99);
 assert(stqr_async_pending(c)==1 && !c->durability_lost && !socket.calls[0x122] && !socket.calls[0x119]);
 put(&socket.replies,socket.space_held.p,socket.space_held.n);drop(&socket.space_held);
 while(!capacity.called)assert(stqr_poll(c,0)>0);
 assert(!capacity.error && space.used==1024 && space.total==4096 && space.free==3072 && space.available==2048 && space.quota==4096 && space.quota_limited);
 assert(!stqr_async_pending(c));stqr_close(c);
 puts("C delayed STATFS allows independent GET and CAS completions without fences");
}
static void space_send_cancellation(bool asynchronous,bool definitely_unsent) {
 struct stqr_socket socket={.hold=1};stqr_client *c=space_client(&socket);
 struct result capacity={0},write={0};stqr_space space={.total=99};
 stqr_object_id object={{7}};stqr_options options={.accepted=1};options.request_id.bytes[0]=1;
 assert(!stqr_cas_async(c,object,1,0,"old!",4,"new!",4,&options,completed,&write));
 socket.fail_space_send=definitely_unsent?1:2;
 int err=asynchronous?stqr_bucket_space_async(c,&space,completed,&capacity):stqr_bucket_space(c,&space);
 assert(err==-EINTR && space.total==99 && !capacity.called);
 if(definitely_unsent) {
  assert(!write.called && !c->durability_lost && c->socket && stqr_async_pending(c)==1);
  put(&socket.replies,socket.held.p,socket.held.n);drop(&socket.held);
  while(!write.called)assert(stqr_poll(c,0)>0);
  assert(!write.error && !c->durability_lost && !stqr_async_pending(c));
 } else {
  assert(write.called && write.error==-EINPROGRESS && c->durability_lost && !c->socket);
 }
 stqr_close(c);
 printf("C STATFS cancellation async=%d definite_unsent=%d preserves_pending_mutation=%d\n",asynchronous,definitely_unsent,definitely_unsent);
}
static void ordered_update_frame(struct stqr_socket *socket,stqr_id sid,unsigned cursor,char value) {
    struct buf body={0},wire={0};stqr_u8 rid[16]={99},frame[4]={0x82,0};size_t h=2;
    put(&body,sid.bytes,16);number(&body,cursor,8);
    number(&body,0,4);number(&body,1,4);number(&body,0,1);number(&body,0,8);number(&body,1,8);
    number(&body,0,1);number(&body,1,8);blob(&body,&value,1);
    number(&wire,1,1);number(&wire,3,1);number(&wire,0x112,2);put(&wire,rid,16);put(&wire,body.p,body.n);
    if(wire.n<126)frame[1]=(stqr_u8)wire.n;else{frame[1]=126;frame[2]=(stqr_u8)(wire.n>>8);frame[3]=(stqr_u8)wire.n;h=4;}
    put(&socket->replies,frame,h);put(&socket->replies,wire.p,wire.n);drop(&body);drop(&wire);
}
struct ordered_view {unsigned cursor;char value;};
static void ordered_update(void *arg,const stqr_update *u) {
    struct ordered_view *view=arg;if(!u)return;assert(u->change==0&&u->cursor==view->cursor+1&&u->size==1);
    view->cursor=(unsigned)u->cursor;view->value=*(const char*)u->data;
}
struct scoped_result {struct result result;stqr_transport_scope *scope;};
static void scoped_completed(void *arg,int error,int status,void *data,size_t n,const stqr_info *info) {
    struct scoped_result *r=arg;assert(!error&&r->scope->session==1);
    completed(&r->result,error,status,data,n,info);
}
static void scoped_mutation_push_order(void) {
    struct stqr_socket socket={0},other_socket={0};stqr_client *c=sq_alloc(sizeof(*c));
    struct result sub={0},reply={0};stqr_object_id object={{17}};stqr_id sid={{19}};stqr_u64 cursor=0;
    stqr_options options={.accepted=1};stqr_transport_scope scope={0};struct ordered_view view={1,'B'};
    assert(c);c->socket=&socket;c->bucket.bytes[0]=1;c->scope_client.bytes[0]=91;c->scope_sequence=c->scope_session=1;
    c->capabilities=STQR_CAP_DURABILITY|STQR_CAP_SUBSCRIPTIONS|STQR_CAP_ORDERED_MUTATION_PUSH;
    assert(!stqr_subscribe_async(c,object,sid,&cursor,completed,&sub));while(!sub.called)assert(stqr_poll(c,0)>0);
    assert(!sub.error&&stqr_subscription_ordered(c,sid));stqr_set_update_handler(c,ordered_update,&view);
    options.request_id.bytes[0]=81;socket.hold=1;struct scoped_result first={.scope=&scope};
    assert(!stqr_cas_scoped_async(c,object,1,0,"A",1,"B",1,&options,&scope,scoped_completed,&first));
    ordered_update_frame(&socket,sid,2,'A');ordered_update_frame(&socket,sid,3,'B');
    put(&socket.replies,socket.held.p,socket.held.n);drop(&socket.held);socket.hold=0;
    while(!first.result.called)assert(stqr_poll(c,0)>0);
    assert(!first.result.error&&view.cursor==3&&view.value=='B'&&scope.session==1&&stqr_subscription_scope_matches(c,sid,&scope));
    struct sq_channel *original=c->active,*other=sq_alloc(sizeof(*other));assert(other);save_channel(c);
    other->socket=&other_socket;other->scope_session=2;other->capabilities=c->capabilities;other->next=c->channels;c->channels=other;c->channel_count++;
    load_channel(c,other);memset(&reply,0,sizeof(reply));options.request_id.bytes[0]=82;
    assert(!stqr_cas_scoped_async(c,object,1,0,"A",1,"B",1,&options,&scope,completed,&reply));
    while(!reply.called)assert(stqr_poll(c,0)>0);
    // Identical bytes and zero HDD runtime do not certify another owner's SID.
    assert(!reply.error&&scope.session==2&&!stqr_subscription_scope_matches(c,sid,&scope));
    load_channel(c,original);assert(stqr_subscription_ordered(c,sid));
    scope.client=c->scope_client;scope.session=1;assert(stqr_subscription_scope_matches(c,sid,&scope));
    c->scope_session=3;assert(!stqr_subscription_scope_matches(c,sid,&scope));c->scope_session=1;
    c->capabilities&=~(stqr_u64)STQR_CAP_ORDERED_MUTATION_PUSH;assert(!stqr_subscription_ordered(c,sid)&&!stqr_subscription_scope_matches(c,sid,&scope));
    memset(&reply,0,sizeof(reply));options.request_id.bytes[0]=83;
    assert(!stqr_cas_scoped_async(c,object,1,0,"A",1,"B",1,&options,&scope,completed,&reply));while(!reply.called)assert(stqr_poll(c,0)>0);assert(!scope.session);
    c->capabilities|=STQR_CAP_ORDERED_MUTATION_PUSH;memset(&reply,0,sizeof(reply));options.request_id.bytes[0]=84;socket.hold=1;
    assert(!stqr_cas_scoped_async(c,object,1,0,"A",1,"B",1,&options,&scope,completed,&reply));c->scope_session=4;
    put(&socket.replies,socket.held.p,socket.held.n);drop(&socket.held);socket.hold=0;while(!reply.called)assert(stqr_poll(c,0)>0);assert(!scope.session);
    scope.session=99;memset(scope.client.bytes,99,16);
    assert(stqr_cas_scoped_async(c,object,1,0,"A",1,"B",1,NULL,&scope,completed,&reply)==-EINVAL && !scope.session && zero(scope.client.bytes,16));
    assert(!socket.calls[0x122]&&!socket.calls[0x119]&&!other_socket.calls[0x122]&&!other_socket.calls[0x119]);
    stqr_close(c);
    puts("C ordered scoped CAS dispatches A2/B3 before ACK; owner/session/cap/invalid-argument fallbacks are conservative; no fences");
}
static void interrupted_poll_preserves_session(int receive) {
    struct stqr_socket socket={0};
    stqr_client *c=sq_alloc(sizeof(*c));
    struct sq_channel *owner=sq_alloc(sizeof(*owner));
    struct result write={0};
    assert(c&&owner);
    c->bucket.bytes[0]=1;c->channels=owner;c->channel_count=1;
    owner->socket=&socket;
    owner->capabilities=STQR_CAP_DURABILITY|STQR_CAP_CONNECTION_SYNC;
    load_channel(c,owner);
    stqr_options options={.accepted=1};
    options.request_id.bytes[0]=84;
    stqr_object_id object={{7}};
    assert(!stqr_cas_async(c,object,1,0,"old!",4,"new!",4,&options,completed,&write));
    assert(c->async_count==1&&!write.called);
    if(receive)socket.interrupt_recv=1;else socket.interrupt_wait=1;
    assert(stqr_poll(c,0)==-EINTR);
    assert(c->socket==&socket&&!socket.closed&&!c->active->receive_error);
    assert(c->async_count==1&&!write.called&&!any_lost(c));
    assert(stqr_poll(c,0)>0);
    assert(write.called==1&&!write.error&&write.status==200);
    assert(!c->async_count&&!any_lost(c));
    stqr_close(c);
    puts(receive?"C interrupted receive keeps live session and in-flight write":
                 "C interrupted wait keeps live session and in-flight write");
}
static void encrypted_observation_scope(void) {
    struct stqr_socket socket={0};
    stqr_client c={.socket=&socket,.scope_session=1};
    stqr_object_id id={{1}},other={{2}};
    stqr_u8 key[32]={1},id_key[32]={2},*encrypted=NULL,*clear=NULL;
    void *wire=NULL;
    size_t n=0,wire_n=0,clear_n=0;
    assert(!sq_bucket_crypto_init(&c.crypto,key,id_key));
    assert(!sq_encrypt_value(&c.crypto,id.bytes,"abcd",4,&encrypted,&n));
    remember_wire(&c,id,encrypted,n);
    assert(!take_wire(&c,other,0,1,"bc",2,&wire,&wire_n,&clear,&clear_n));
    c.scope_session++;
    assert(!take_wire(&c,id,0,1,"bc",2,&wire,&wire_n,&clear,&clear_n));
    c.scope_session--;
    c.bucket.bytes[0]++;
    assert(!take_wire(&c,id,0,1,"bc",2,&wire,&wire_n,&clear,&clear_n));
    c.bucket.bytes[0]--;
    assert(take_wire(&c,id,0,1,"bc",2,&wire,&wire_n,&clear,&clear_n));
    assert(wire==encrypted && wire_n==n && clear_n==4 && !memcmp(clear,"abcd",4));
    sq_free(wire);
    sq_secret_free(clear,clear_n);
    assert(!c.observation.wire);
    sq_bucket_crypto_free(&c.crypto);
}

/* Reject the first raw CAS before transport. Both callers must submit CAS
 * directly and report the submission failure without an inline callback. */
static void encrypted_observed_cas(void) {
    for(int async=0;async<=1;async++) {
        struct stqr_socket socket={0};
        stqr_client *c=space_client(&socket);
        stqr_u8 key[32]={1}, *encrypted=NULL;
        stqr_object_id object={{7}};
        stqr_options options={0};
        struct result result={0};
        stqr_info info={0};
        size_t n=0;
        assert(!sq_bucket_crypto_init(&c->crypto,key,key));
        c->encrypted=c->encryption_ready=1;
        c->scope_session=1;
        assert(!sq_encrypt_value(&c->crypto,object.bytes,"abcd",4,&encrypted,&n));
        remember_wire(c,object,encrypted,n);
        options.request_id.bytes[0]=1;
        if(async)
            assert(stqr_cas_async(c,object,0,1,"bc",2,"xy",2,&options,completed,&result));
        else
            assert(stqr_cas(c,object,0,1,"bc",2,"xy",2,&options,&info));
        assert(socket.calls[0x108]==1 && !socket.calls[0x100]);
        assert(!result.called && !stqr_async_pending(c) && !c->crypto_internal);
        stqr_close(c);
    }
}

static void encrypted_range_request(void) {
    for(int async=0;async<=1;async++) {
        struct stqr_socket socket={0};
        stqr_client *c=space_client(&socket);
        stqr_u8 key[32]={1};
        stqr_object_id object={{7}};
        struct result result={0};
        void *data=NULL;
        size_t n=0;
        stqr_info info={0};
        assert(!sq_bucket_crypto_init(&c->crypto,key,key));
        c->encrypted=c->encryption_ready=1;
        if(async)
            assert(stqr_get_range_async(c,object,255*4096,4096,completed,&result));
        else
            assert(stqr_get_range(c,object,255*4096,4096,&data,&n,&info));
        assert(socket.calls[0x101]==1 && !socket.calls[0x100]);
        assert(!result.called && !data && !n && !stqr_async_pending(c));
        assert(!c->crypto_internal);
        stqr_close(c);
    }
}
static void bounded_send_scratch(void) {
    struct stqr_socket socket={.fail_send=1}, other={0};
    struct sq_channel channel={.socket=&other,.scope_session=2};
    stqr_client c={.socket=&socket,.scope_session=1};
    static const stqr_u8 payload[8192]={1};
    assert(frame_send(&c,2,payload,4096)==-EIO);
    assert(c.send_capacity==4104);
    stqr_u8 *scratch=c.send_buffer;
    reject_allocation=1;
    assert(frame_send(&c,2,payload,128)==-EIO);
    assert(frame_send(&c,2,payload,sizeof(payload))==-ENOMEM);
    reject_allocation=0;
    assert(frame_send(&c,2,payload,sizeof(payload))==-EIO);
    assert(c.send_buffer==scratch && c.send_capacity==4104);
    load_channel(&c,&channel);
    assert(!c.send_buffer && !c.send_capacity);
    other.fail_send=1;
    assert(frame_send(&c,2,payload,128)==-EIO);
    broken(&c);
    assert(!c.send_buffer && !c.send_capacity);
}

static void request_body_ownership(void) {
    for(int cancel=0;cancel<=1;cancel++) {
        struct stqr_socket socket={0};
        stqr_client *c=space_client(&socket);
        stqr_object_id object={{7}};
        stqr_id id={{42}};
        struct result result={0};
        struct buf body={0};
        reference(c,&body,object);
        number(&body,0,1);
        stqr_u8 *allocation=body.p;
        assert(allocation && !async_submit(c,0x100,&body,id,object,0,0,0,0,completed,&result));
        assert(!body.p && !body.n && !body.cap);
        drop(&body);
        assert(async_find(c,id.bytes)->body.p==allocation);
        if(!cancel) {
            assert(stqr_poll(c,100)>0);
            assert(result.called==1 && !result.error);
        }
        stqr_close(c);
        assert(result.called==1 && (!cancel || result.error));
    }
}

static void learned_owner_pair(void) {
    struct stqr_socket old={.redirect=2},next={.boot=2};
    struct sq_channel *left=sq_alloc(sizeof(*left)),*right=sq_alloc(sizeof(*right));
    stqr_client *c=sq_alloc(sizeof(*c));stqr_object_id object={{7}};
    assert(c&&left&&right);c->bucket.bytes[0]=1;c->channels=left;left->next=right;c->channel_count=2;
    left->socket=&old;right->socket=&next;left->capabilities=right->capabilities=STQR_CAP_DURABILITY;
    strcpy(left->authority,"owner-a:80");strcpy(right->authority,"owner-b:80");load_channel(c,left);
    struct buf patch=pair_patch(c->bucket.bytes);stqr_u8 hint[50]={2};
    c->query_valid=1;c->query=object;
    assert(!map_patch(c,patch.p,patch.n,200,hint));drop(&patch);
    stqr_info info;void *data=NULL;size_t n=0;
    for(unsigned i=1;i<=2;i++){
        assert(!stqr_get(c,object,&data,&n,&info));stqr_free(data);
        assert(!stqr_stat(c,object,&info));
        assert(next.calls[0x100]==i && next.calls[0x107]==i && !old.calls[0x100] && !old.calls[0x107]);
        stqr_options options={.accepted=1};options.request_id.bytes[0]=i;
        if(i==2)old.redirect=1; /* Late 301 to B after learning the newer primary A. */
        assert(!stqr_put(c,object,"new!",4,&options,&info));
        assert(old.calls[0x118]==(i==2?3:1) && next.calls[0x118]==1);
        assert(c->routes->revision==42);
    }
    stqr_close(c);
}
static void cold_owner_pair(int write,enum lookup_case fail) {
    struct route_trace trace={.write=write,.fail=fail,.id={{42}}};
    struct stqr_socket old={.trace=&trace,.boot=1},next={.trace=&trace,.boot=2};
    struct sq_channel *left=sq_alloc(sizeof(*left)),*right=sq_alloc(sizeof(*right));
    stqr_client *c=sq_alloc(sizeof(*c));stqr_object_id object={{7}};
    assert(c&&left&&right);c->bucket.bytes[0]=1;c->channels=left;left->next=right;c->channel_count=2;
    left->socket=&old;right->socket=&next;left->capabilities=right->capabilities=8;
    strcpy(left->authority,"owner-a:80");strcpy(right->authority,"owner-b:80");
    load_channel(c,write?right:left);c->nonblocking_owners=1;
    struct stqr_socket *seed=c->socket;seed->hold=1;
    struct result r={0};stqr_options options={.request_id=trace.id};
    assert(!(write?stqr_delete_async(c,object,&options,completed,&r):stqr_get_async(c,object,completed,&r)));
    assert(seed->calls[0x10b]==1 && !trace.step && !stqr_poll(c,0) && !r.called);
    if(fail==DISCONNECTED) {
        disconnect_channels(c);
        assert(r.called==1 && r.error==-ECONNRESET && !any_lost(c) && !trace.step);
        stqr_close(c);return;
    }
    if(fail==NO_OWNER)left->socket=NULL;
    seed->hold=0;put(&seed->replies,seed->held.p,seed->held.n);drop(&seed->held);
    for(unsigned i=0;i<5&&!r.called;i++)assert(stqr_poll(c,0)>0);
    assert(r.called==1 && !any_lost(c));
    if(fail==NO_OWNER)assert(r.error==-ENOTCONN && c->failed_owner.owner==left->owner_id && !trace.step);
    else if(fail==UNAVAILABLE)assert(r.error && r.status==503 && !trace.step);
    else {
        assert(trace.step==(write?2U:3U));
        if(fail==LOOP)assert(r.error==-ELOOP);
        else assert(!r.error && r.status==200);
    }
    stqr_close(c);
}
int main(void) {
    cold_owner_pair(0,ROUTED);cold_owner_pair(1,ROUTED);
    cold_owner_pair(0,LOOP);cold_owner_pair(1,LOOP);
    cold_owner_pair(1,UNAVAILABLE);cold_owner_pair(1,DISCONNECTED);cold_owner_pair(1,NO_OWNER);
    puts("Cold MAP_GET precedes GET NEW OLD NEW and DELETE OLD NEW with stable IDs");
    learned_owner_pair();
    request_body_ownership();
    encrypted_observation_scope();
    encrypted_observed_cas();
    encrypted_range_request();
    interrupted_poll_preserves_session(0);
    interrupted_poll_preserves_session(1);
    bounded_send_scratch();
    scoped_mutation_push_order();
    discard_has_no_pending_or_fence();
    for(unsigned invalid=0;invalid<=8;invalid++)late_invalidation_after_discard(invalid);
    discard_no_send_preserves_other_write(1);discard_no_send_preserves_other_write(0);
    retirement_drains_before_fresh_subscribe();retirement_owner_teardown_and_reuse();retirement_mixed_owner_middle_unlink();
    rejected_handshake();rejected_later_stream_frame(2);rejected_later_stream_frame(3);
    rejected_before_transport(0,SQ_SEND_NOT_SUBMITTED);rejected_before_transport(1,SQ_SEND_NOT_SUBMITTED);
    rejected_before_transport(0,-EINTR);rejected_before_transport(1,-EINTR);allocation_before_transport();
    space_wait_does_not_hold_other_results();space_send_cancellation(false,false);space_send_cancellation(true,false);
    space_send_cancellation(false,true);space_send_cancellation(true,true);
    control_before_cas_reply(9);control_before_cas_reply(10);
    control_without_reply(0x89,1);control_without_reply(0x8a,1);
    control_without_reply(0x88,-ECONNRESET);control_without_reply(0x09,-EPROTO);
    failed_fence(0);failed_fence(1);successful_fence();confirmed_and_legacy_marks();
    acknowledged_prefix_recovers(0,0);acknowledged_prefix_recovers(0,1);acknowledged_prefix_recovers(503,0);acknowledged_prefix_recovers(410,0);
    unknown_mutation_stays_uncertain(0);unknown_mutation_stays_uncertain(1);
    new_boot_activity_preserves_known_prefixes(48,0,1);new_boot_activity_preserves_known_prefixes(48,1,1);
    new_boot_activity_preserves_known_prefixes(49,0,2);new_boot_activity_preserves_known_prefixes(49,1,2);
    known_prefix_bound_fails_closed();
    recovered_prefix_preserves_later_writes();recovery_joins_independent_owners();
    overlapping_recovery_fences(0);overlapping_recovery_fences(503);
    observation_and_capacity_never_sync();dirty_owner_pool_preserves_explicit_cut();
    overlapping_legacy_fences();legacy_sync_joins_result();redirected_result_precedes_fence();synchronous_space_keeps_reply_owner();close_cancels_deferred_fence(0);close_cancels_deferred_fence(1);clean_eviction_preserves_deferred_fence();
    puts("C fences are explicit; ordinary bursts and close never checkpoint");return 0;
}
