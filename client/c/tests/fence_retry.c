/* SPDX-License-Identifier: GPL-3.0-only */
#define main prior_state_regressions
#include "async_state.c"
#undef main
static stqr_client *retry_fixture(struct stqr_socket *socket) {
    stqr_client *c=sq_alloc(sizeof(*c));struct sq_channel *owner=sq_alloc(sizeof(*owner));assert(c&&owner);
    c->bucket.bytes[0]=1;c->channels=owner;c->channel_count=1;c->timeout=1000;
    owner->socket=socket;owner->capabilities=STQR_CAP_DURABILITY|STQR_CAP_CONNECTION_SYNC;
    load_channel(c,owner);c->pending_mark.boot.bytes[0]=1;c->pending_mark.sequence=7;
    return c;
}
static void drain_fence(stqr_client *c,struct result *r) {
    stqr_u64 deadline=sq_now_ms()+1500;
    while(!r->called&&sq_now_ms()<deadline)assert(stqr_poll(c,1)>=0);
    assert(r->called==1);
}
static void own_fence_503(int prefix) {
    struct stqr_socket socket={.sequence=7};stqr_client *c=retry_fixture(&socket);struct result r={0};
    if(prefix){socket.through_failures=1;c->detached_mark=c->pending_mark;memset(&c->pending_mark,0,sizeof(c->pending_mark));}
    else socket.fence_failures=1;
    assert(!stqr_connection_sync_async(c,completed,&r));
    drain_fence(c,&r);assert(!r.error);
    if(prefix)assert(socket.calls[0x119]==2&&!socket.through_id_changed&&!socket.through_body_changed);
    else assert(socket.calls[0x122]==2&&!socket.fence_id_changed);
    assert(!socket.calls[0x118]);stqr_close(c);
}
static void terminal_prefix(void) {
    struct stqr_socket socket={.sequence=7,.through_status=410};stqr_client *c=retry_fixture(&socket);struct result r={0};
    c->detached_mark=c->pending_mark;memset(&c->pending_mark,0,sizeof(c->pending_mark));
    assert(!stqr_connection_sync_async(c,completed,&r));drain_fence(c,&r);
    assert(r.error==status_errno(410)&&socket.calls[0x119]==1&&c->detached_mark.sequence==7);stqr_close(c);
}
static void deferred_write_503(void) {
    struct stqr_socket socket={.sequence=7,.fence_status=503};stqr_client *c=retry_fixture(&socket);struct result r={0};
    struct sq_async *write=ticket(c,c->active,1,1);write->error=status_errno(503);write->status=503;c->async_sequence=1;
    assert(!stqr_connection_sync_async(c,completed,&r));drain_fence(c,&r);
    assert(r.error==status_errno(503)&&socket.calls[0x122]==1);stqr_close(c);
}
static void retry_close(void) {
    struct stqr_socket socket={.sequence=7,.fence_status=503};stqr_client *c=retry_fixture(&socket);struct result r={0};
    assert(!stqr_connection_sync_async(c,completed,&r));assert(stqr_poll(c,0)>0);
    assert(!r.called&&socket.calls[0x122]==1);
    /* Poll remains nonblocking, and no retry is emitted before its wakeup. */
    for(int i=0;i<8;i++)assert(stqr_poll(c,0)==0);
    assert(socket.calls[0x122]==1);stqr_close(c);assert(r.called==1&&r.error);
}
/* Simulate the public poll/reconnect driver's replacement socket. The SDK
 * must retain the logical callback and recover its old receipt, not certify
 * that receipt using an empty fence on this replacement connection. */
static void network_known_prefix(int close_waiting,int terminal) {
    struct stqr_socket old={.sequence=7,.hold_fence=1};
    struct stqr_socket replacement={.sequence=9,.hold_through=1,.through_exact=1};
    stqr_client *c=retry_fixture(&old);struct result r={0};
    struct sq_channel *owner=c->active;
    assert(!c->nonblocking_owners); /* Public async mode, not kernel-only. */
    assert(!stqr_connection_sync_async(c,completed,&r));
    broken(c);
    assert(!r.called&&c->sync_waiting&&owner->detached.sequence==7&&stqr_async_pending(c)>0);
    if(close_waiting) {stqr_close(c);assert(r.called==1&&r.error);return;}
    if(terminal) {async_sync_reconnect_failure(c,owner,-EACCES);assert(r.called==1&&r.error==-EACCES);stqr_close(c);return;}
    c->socket=&replacement;save_channel(c);
    assert(stqr_poll(c,0)>=0);
    assert(replacement.calls[0x119]==1&&!replacement.calls[0x122]&&!r.called);
    /* Later acknowledged work is outside this old cut. A proof for seven
     * cannot retire it, even though the replacement owner also has sequence9. */
    c->pending_mark.boot.bytes[0]=1;c->pending_mark.sequence=9;save_channel(c);
    struct buf mark={.p=replacement.through_body,.n=40,.pos=16};stqr_commit_mark requested;
    assert(!decode_mark(&mark,&requested)&&requested.sequence==7);
    release_held(&replacement);replacement.hold_through=0;
    drain_fence(c,&r);
    assert(!r.error&&c->pending_mark.sequence==9&&!c->detached_mark.sequence&&!stqr_async_pending(c));
    assert(!replacement.calls[0x118]&&!replacement.calls[0x122]);stqr_close(c);
}
static void network_unknown_stays_terminal(void) {
    struct stqr_socket socket={.sequence=7,.hold_fence=1};stqr_client *c=retry_fixture(&socket);struct result r={0};
    ticket(c,c->active,1,1);c->async_sequence=1;
    assert(!stqr_connection_sync_async(c,completed,&r));broken(c);
    assert(r.called==1&&r.error&&any_lost(c));stqr_close(c);
}
static void network_clean_read_only(void) {
    struct stqr_socket socket={.hold_fence=1};stqr_client *c=retry_fixture(&socket);struct result r={0};
    memset(&c->pending_mark,0,sizeof(c->pending_mark));
    assert(!stqr_connection_sync_async(c,completed,&r));broken(c);
    assert(r.called==1&&!r.error&&!c->sync_waiting&&!any_lost(c));stqr_close(c);
}
static void sync_503_budget(void) {
    struct stqr_socket socket={.sequence=7,.fence_status=503};stqr_client *c=retry_fixture(&socket);
    c->timeout=70;stqr_u64 started=sq_now_ms();
    assert(stqr_sync(c)==-ETIMEDOUT);
    assert(sq_now_ms()-started<500&&c->timeout==70&&socket.calls[0x122]>=2);
    stqr_close(c);
}
static void later_write_survives_fence_retry(void) {
    struct stqr_socket socket={.sequence=7,.fence_failures=1};stqr_client *c=retry_fixture(&socket);
    struct result fence={0},write={0};stqr_options options={.accepted=1};options.request_id.bytes[0]=82;
    assert(!stqr_connection_sync_async(c,completed,&fence));assert(stqr_poll(c,0)>0&&!fence.called);
    assert(!stqr_put_result_async(c,(stqr_object_id){{8}},"late",4,&options,completed,&write));
    drain_fence(c,&write);assert(!write.error&&c->pending_mark.sequence==8);
    drain_fence(c,&fence);
    assert(!fence.error&&socket.calls[0x118]==1&&c->pending_mark.sequence==8);
    stqr_close(c);
}
static void retained_unknown_stays_terminal(void) {
    struct stqr_socket socket={.sequence=7,.hold=1};stqr_client *c=retry_fixture(&socket);
    struct result write={0},fence={0};stqr_options options={.accepted=1};options.request_id.bytes[0]=83;
    c->capabilities|=STQR_CAP_RESTART_RECONCILIATION;
    c->node.bytes[0]=1;c->cluster.bytes[0]=2;c->process_boot.bytes[0]=3;c->write_epoch.bytes[0]=4;save_channel(c);
    assert(!stqr_put_result_async(c,(stqr_object_id){{8}},"data",4,&options,completed,&write));
    assert(!stqr_connection_sync_async(c,completed,&fence));broken(c);
    assert(write.called==1&&write.error==-EINPROGRESS&&fence.called==1&&fence.error);
    assert(stqr_uncertain_pending(c)==1&&!c->durability_lost&&any_lost(c));stqr_close(c);
}
/* A dropped reply leaves one object uncertain. Creating an unrelated inode
 * must still reach the owner, even when only the socket was replaced. */
static void unrelated_create_after_lost_cas(int restart) {
    struct stqr_socket old={.sequence=7,.hold=1},next={.sequence=8};
    stqr_client *c=retry_fixture(&old);
    struct result write={0},fresh={0},fence={0};
    stqr_options options={.accepted=1};
    stqr_object_id original={{8}},other={{9}};
    options.request_id.bytes[0]=83;
    c->capabilities|=STQR_CAP_RESTART_RECONCILIATION;
    c->node.bytes[0]=1;c->cluster.bytes[0]=2;c->process_boot.bytes[0]=3;
    c->write_epoch.bytes[0]=4;save_channel(c);
    assert(!stqr_cas_async(c,original,1,0,"old!",4,"new!",4,&options,completed,&write));
    broken(c);
    assert(write.called==1&&write.error==-EINPROGRESS&&stqr_uncertain_pending(c)==1);
    c->socket=&next;c->process_boot.bytes[0]+=restart;save_channel(c);
    assert(stqr_cas_async(c,original,1,0,"old!",4,"new!",4,&options,completed,&fresh)==-ESTALE);
    options.request_id.bytes[0]=84;
    if(!restart)
        assert(stqr_cas_async(c,original,1,0,"old!",4,"diff",4,&options,completed,&fresh)==-ESTALE);
    assert(stqr_cas_async(c,other,0,0,"old!",4,"new!",4,&options,completed,&fresh)==-ESTALE);
    assert(!next.calls[0x118]&&!fresh.called);
    options.absent=1;
    assert(!stqr_cas_async(c,other,1,0,NULL,0,"file",4,&options,completed,&fresh));
    drain_fence(c,&fresh);
    assert(!fresh.error&&next.calls[0x118]==1&&stqr_uncertain_pending(c)==1);
    assert(stqr_connection_sync_async(c,completed,&fence)==-ESTALE&&!fence.called);
    stqr_close(c);
}
static void two_owner_network_recovery(void) {
    struct stqr_socket left={.boot=1,.sequence=7,.hold_fence=1},right={.boot=2,.sequence=8,.hold_fence=1};
    struct stqr_socket new_left={.boot=1,.sequence=7},new_right={.boot=2,.sequence=8};
    stqr_client *c=retry_fixture(&left);struct sq_channel *a=c->active,*b=sq_alloc(sizeof(*b));assert(b);
    save_channel(c);b->socket=&right;b->capabilities=a->capabilities;b->pending.boot.bytes[0]=2;b->pending.sequence=8;
    a->next=b;c->channel_count=2;struct result fence={0};
    assert(!stqr_connection_sync_async(c,completed,&fence));
    load_channel(c,a);broken(c);load_channel(c,b);broken(c);assert(!fence.called&&c->sync_waiting);
    c->socket=&new_left;load_channel(c,a);c->socket=&new_left;save_channel(c);
    load_channel(c,b);c->socket=&new_right;save_channel(c);
    drain_fence(c,&fence);assert(!fence.error);
    assert(new_left.calls[0x119]==1&&new_right.calls[0x119]==1&&!new_left.calls[0x122]&&!new_right.calls[0x122]);
    assert(new_left.through_boots==(1U<<1)&&new_right.through_boots==(1U<<2));stqr_close(c);
}
static void malformed_fence_is_terminal(void) {
    struct stqr_socket socket={.sequence=7,.hold_fence=1};stqr_client *c=retry_fixture(&socket);struct result r={0};
    assert(!stqr_connection_sync_async(c,completed,&r));
    drop(&socket.held);const stqr_u8 invalid[]={0x09,0};put(&socket.replies,invalid,sizeof(invalid));
    assert(stqr_poll(c,0)==-EPROTO);
    assert(r.called==1&&r.error==-EPROTO&&!c->sync_waiting);stqr_close(c);
}
static void global_reconnect_preserves_remote_notification(void) {
    struct stqr_socket old={.sequence=7,.hold_fence=1},seed={0},new_seed={0},replacement={.sequence=7};
    stqr_client *c=retry_fixture(&old);struct sq_channel *a=c->active,*b=sq_alloc(sizeof(*b));assert(b);
    save_channel(c);b->socket=&seed;b->capabilities=a->capabilities;a->next=b;c->channel_count=2;
    struct result fence={0};assert(!stqr_connection_sync_async(c,completed,&fence));
    load_channel(c,a);broken(c);load_channel(c,b);disconnect_channels(c);
    load_channel(c,b);c->socket=&new_seed;save_channel(c);
    assert(!fence.called&&stqr_async_pending(c)>0);
    assert(stqr_poll(c,0)==-ENOTCONN);
    stqr_request_owner failed;assert(!stqr_failed_owner(c,&failed)&&failed.owner==a->owner_id);
    load_channel(c,a);c->socket=&replacement;a->receive_error=0;save_channel(c);
    drain_fence(c,&fence);assert(!fence.error&&replacement.calls[0x119]==1&&!stqr_async_pending(c));
    stqr_close(c);
}
static void barrier_started_while_owner_closed(void) {
    struct stqr_socket old={.sequence=7},replacement={.sequence=7};stqr_client *c=retry_fixture(&old);struct result r={0};
    struct sq_channel *owner=c->active;broken(c);
    assert(!stqr_connection_sync_async(c,completed,&r));
    assert(!r.called&&stqr_async_pending(c)>0&&stqr_poll(c,0)==-ENOTCONN);
    c->socket=&replacement;owner->receive_error=0;save_channel(c);
    drain_fence(c,&r);assert(!r.error&&replacement.calls[0x119]==1&&!replacement.calls[0x122]);stqr_close(c);
}
int main(void) {
    own_fence_503(0);own_fence_503(1);terminal_prefix();deferred_write_503();retry_close();
    network_known_prefix(0,0);network_known_prefix(1,0);network_known_prefix(0,1);
    unrelated_create_after_lost_cas(0);unrelated_create_after_lost_cas(1);
    network_unknown_stays_terminal();network_clean_read_only();sync_503_budget();
    later_write_survives_fence_retry();retained_unknown_stays_terminal();two_owner_network_recovery();
    malformed_fence_is_terminal();
    global_reconnect_preserves_remote_notification();
    barrier_started_while_owner_closed();
    prior_state_regressions();puts("FENCE_RETRY_OK");return 0;
}
