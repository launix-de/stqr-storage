/* SPDX-License-Identifier: GPL-3.0-only */
/* Reuse the real SDK and deterministic framed peer, not a model of its state. */
#define main legacy_async_state_main
#include "async_state.c"
#undef main

static void identity(stqr_client *c,struct sq_channel *s,struct stqr_socket *socket,
                     unsigned node,unsigned cluster,unsigned process,unsigned epoch,int resumed) {
    c->active=s;c->socket=socket;c->accepted_visibility=1;
    c->capabilities=STQR_CAP_DURABILITY|STQR_CAP_CONNECTION_SYNC|STQR_CAP_RESTART_RECONCILIATION;
    c->node=(stqr_id){{0}};c->node.bytes[0]=node;
    c->cluster=(stqr_id){{0}};c->cluster.bytes[0]=cluster;
    c->process_boot=(stqr_id){{0}};c->process_boot.bytes[0]=process;
    c->write_epoch=(stqr_id){{0}};c->write_epoch.bytes[0]=epoch;c->write_epoch_resumed=resumed;
    socket->boot=epoch;save_channel(c);
}
static stqr_client *fixture(struct sq_channel **owner,struct stqr_socket *socket) {
    stqr_client *c=sq_alloc(sizeof(*c));struct sq_channel *s=sq_alloc(sizeof(*s));assert(c&&s);
    c->channels=s;c->channel_count=1;c->bucket.bytes[0]=9;c->scope_session=1;
    strcpy(c->host,"same-owner");strcpy(c->authority,"same-owner:80");c->port=80;
    identity(c,s,socket,1,2,3,4,0);*owner=s;return c;
}
static void poll_result(stqr_client *c,struct result *r) {
    for(unsigned i=0;i<20&&!r->called;i++)assert(stqr_poll(c,0)>=0);
    assert(r->called==1);
}
static void cas_restart(void) {
    struct stqr_socket old={.hold=1},replacement={.reply_length=4};struct sq_channel *owner;
    stqr_client *c=fixture(&owner,&old);stqr_options options={.accepted=1};options.request_id.bytes[0]=7;
    struct result original={0},replayed={0},fence={0};stqr_object_id object={{8}};
    stqr_transport_scope scope={0};
    assert(!stqr_cas_scoped_async(c,object,1,0,"old!",4,"new!",4,&options,&scope,completed,&original));
    size_t admitted=c->mutation_bytes;
    reject_allocation=1;broken(c);reject_allocation=0; /* Disconnect must allocate nothing. */
    assert(original.called==1&&original.error==-EINPROGRESS&&!c->async_count);
    assert(!c->durability_lost&&!owner->lost&&stqr_uncertain_pending(c)==1&&c->unknown_bytes==admitted&&!c->mutation_bytes);
    struct sq_unknown *u=unknown_find(c,options.request_id);assert(u&&u->allocation);
    assert(!u->allocation->complete&&!u->allocation->arg&&!u->allocation->scope&&!u->allocation->space&&!u->allocation->cursor);
    assert(stqr_connection_sync_async(c,completed,&fence)==-ESTALE&&!fence.called);
    // Apparent desired bytes do not prove old execution is quiescent. Every
    // wrong identity/domain and SAME process (even resumed) must send NOTHING.
    const unsigned invalid[][5]={{1,2,3,4,1},{9,2,5,4,1},{1,9,5,4,1},{1,2,5,9,1},{1,2,5,4,0}};
    for(unsigned i=0;i<sizeof(invalid)/sizeof(invalid[0]);i++){
        c->scope_session=2;
        identity(c,owner,&replacement,invalid[i][0],invalid[i][1],invalid[i][2],invalid[i][3],invalid[i][4]);
        assert(stqr_reconcile_cas_async(c,options.request_id,completed,&replayed)==-ESTALE);
        assert(!replacement.calls[0x118]&&!replacement.calls[0x122]&&!replacement.calls[0x119]);
    }
    identity(c,owner,&replacement,1,2,5,4,1);
    assert(!stqr_reconcile_cas_async(c,options.request_id,completed,&replayed));
    struct sq_async *noop=async_find(c,options.request_id.bytes);assert(noop&&unknown_noop_matches(u,noop));
    poll_result(c,&replayed);assert(!replayed.error&&u->reconciled&&c->unknown_count==1);
    assert(!replacement.calls[0x122]&&!replacement.calls[0x119]);
    assert(!stqr_connection_sync_async(c,completed,&fence));poll_result(c,&fence);
    assert(!fence.error&&replacement.calls[0x122]==1&&!c->unknown_count&&!c->unknown_bytes&&!c->durability_lost);
    stqr_close(c);
}
static void reconciled_prefix_survives_another_restart(void) {
    struct stqr_socket old={.hold=1},second={.reply_length=4},third={.reply_length=4};struct sq_channel *owner;
    stqr_client *c=fixture(&owner,&old);stqr_options o={.accepted=1};o.request_id.bytes[0]=17;
    stqr_object_id object={{8}};struct result original={0},resolved={0},fence={0};
    assert(!stqr_cas_async(c,object,1,0,"old!",4,"new!",4,&o,completed,&original));broken(c);
    c->scope_session=2;identity(c,owner,&second,1,2,5,4,1);
    assert(!stqr_reconcile_cas_async(c,o.request_id,completed,&resolved));poll_result(c,&resolved);
    assert(!resolved.error&&!unknown_blocks(c)&&c->unknown_count==1);
    broken(c);c->scope_session=3;identity(c,owner,&third,1,2,6,4,1);
    assert(!stqr_connection_sync_async(c,completed,&fence));poll_result(c,&fence);
    assert(!fence.error&&!c->unknown_count&&third.calls[0x119]&&third.calls[0x122]);
    stqr_close(c);
}
static void put_restart(void) {
    struct stqr_socket old={.hold=1},replacement={.reply_length=4};struct sq_channel *owner;
    stqr_client *c=fixture(&owner,&old);stqr_options o={.accepted=1};o.request_id.bytes[0]=11;
    stqr_object_id object={{8}};struct result original={0},resolved={0},fence={0};
    assert(!stqr_put_result_async(c,object,"new!",4,&o,completed,&original));broken(c);
    assert(original.error==-EINPROGRESS&&c->unknown_count==1);
    c->scope_session=2;identity(c,owner,&replacement,1,2,5,4,1);
    assert(stqr_put_result_async(c,object,"new!",4,&o,completed,&resolved)==-ESTALE);
    assert(!replacement.calls[0x118]);
    assert(!stqr_reconcile_cas_async(c,o.request_id,completed,&resolved));poll_result(c,&resolved);
    assert(!resolved.error&&!unknown_blocks(c)&&c->unknown_count==1&&!replacement.calls[0x102]&&!replacement.calls[0x122]);
    assert(!stqr_connection_sync_async(c,completed,&fence));poll_result(c,&fence);
    assert(!fence.error&&!c->unknown_count);stqr_close(c);
}
static void preadmission_memory_and_recovery_reserve(void) {
    struct stqr_socket old={.hold=1},replacement={.reply_length=SQ_CHUNK};struct sq_channel *owner;
    stqr_client *c=fixture(&owner,&old);stqr_object_id object={{8}};
    char *bytes=sq_alloc(SQ_CHUNK);assert(bytes);memset(bytes,'x',SQ_CHUNK);
    stqr_options options={.accepted=1};struct result results[32]={{0}};unsigned count=0;
    for(;;){options.request_id.bytes[0]=(stqr_u8)(count+1);unsigned before=old.calls[0x118];
        int error=stqr_cas_async(c,object,1,0,bytes,SQ_CHUNK,bytes,SQ_CHUNK,&options,completed,&results[count]);
        if(error){assert(error==-ENOBUFS&&old.calls[0x118]==before);break;}
        assert(++count<32);
    }
    assert(count>1&&c->mutation_bytes<=SQ_MUTATION_MEMORY-SQ_RECONCILE_RESERVE);
    size_t admitted=c->mutation_bytes;
    reject_allocation=1;broken(c);reject_allocation=0;
    assert(c->unknown_count==count&&!c->durability_lost&&!owner->lost&&c->unknown_bytes==admitted&&!c->mutation_bytes);
    for(unsigned i=0;i<count;i++)assert(results[i].called==1&&results[i].error==-EINPROGRESS);
    c->scope_session=2;identity(c,owner,&replacement,1,2,5,4,1);
    // The reserve can reconcile a full admitted window one at a time. No
    // automatic Sync or arbitrary post-disconnect request-count cap exists.
    for(struct sq_unknown *u=c->unknown;u;u=u->next){struct result resolved={0};
        assert(!stqr_reconcile_cas_async(c,u->id,completed,&resolved));poll_result(c,&resolved);assert(!resolved.error);
    }
    assert(!unknown_blocks(c)&&c->unknown_count==count&&!replacement.calls[0x122]);
    struct result fence={0};assert(!stqr_connection_sync_async(c,completed,&fence));poll_result(c,&fence);
    assert(!fence.error&&!c->unknown_count&&!c->unknown_bytes);sq_free(bytes);stqr_close(c);
}
static void legacy_and_body_guards(void) {
    struct stqr_socket old={.hold=1},replacement={.reply_length=4};struct sq_channel *owner;
    stqr_client *c=fixture(&owner,&old);stqr_options options={.accepted=1};options.request_id.bytes[0]=7;
    stqr_object_id object={{8}};struct result r={0};
    assert(!stqr_cas_async(c,object,1,0,"old!",4,"new!",4,&options,completed,&r));broken(c);
    c->scope_session=2;identity(c,owner,&replacement,1,2,5,4,1);
    r=(struct result){0};assert(stqr_cas_async(c,object,1,0,"old!",4,"WRNG",4,&options,completed,&r)==-ESTALE);
    assert(!r.called&&!replacement.calls[0x118]&&unknown_blocks(c)); // changed retained arguments are not a retry
    struct result fence={0};assert(stqr_connection_sync_async(c,completed,&fence)==-ESTALE);
    stqr_close(c);
    // Preexisting irreversible loss is not reconstructed by new metadata.
    c=fixture(&owner,&replacement);c->durability_lost=1;identity(c,owner,&replacement,1,2,5,4,1);
    assert(stqr_connection_sync_async(c,completed,&fence)==-ESTALE);stqr_close(c);
}
static void same_process_drain(void) {
    struct stqr_socket old={.hold=1},replacement={.reply_length=4};
    struct sq_channel *owner;
    stqr_client *c=fixture(&owner,&old);
    stqr_options options={.accepted=1};options.request_id.bytes[0]=42;
    stqr_object_id object={{8}};
    struct result r={0},retry={0},fence={0};
    c->socket_id.bytes[0]=19;c->capabilities|=STQR_CAP_SOCKET_DRAIN;save_channel(c);
    assert(!stqr_cas_async(c,object,1,0,"old!",4,"new!",4,&options,completed,&r));
    broken(c);
    assert(r.error==-EINPROGRESS);
    c->scope_session=2;identity(c,owner,&replacement,1,2,3,4,0);
    c->socket_id.bytes[0]=20;c->drained.bytes[0]=18;
    c->capabilities|=STQR_CAP_SOCKET_DRAIN;save_channel(c);
    assert(stqr_cas_async(c,object,1,0,"old!",4,"new!",4,&options,completed,&retry)==-ESTALE);
    assert(!replacement.calls[0x118]);
    c->drained.bytes[0]=19;save_channel(c);
    assert(stqr_connection_sync_async(c,completed,&fence)==-ESTALE);
    assert(stqr_cas_async(c,object,1,0,"old!",4,"WRNG",4,&options,completed,&retry)==-ESTALE);
    assert(!stqr_cas_async(c,object,1,0,"old!",4,"new!",4,&options,completed,&retry));
    poll_result(c,&retry);
    assert(!retry.error && !unknown_blocks(c) && c->unknown_count==1);
    assert(!stqr_connection_sync_async(c,completed,&fence));
    poll_result(c,&fence);
    assert(!fence.error && !c->unknown_count);
    stqr_close(c);
}
int main(void) {
    same_process_drain();
    cas_restart();reconciled_prefix_survives_another_restart();put_restart();preadmission_memory_and_recovery_reserve();legacy_and_body_guards();
    puts("C_RESTART_RECONCILIATION_PASS owned_body quiescence real_fence admission_reserve");return 0;
}
