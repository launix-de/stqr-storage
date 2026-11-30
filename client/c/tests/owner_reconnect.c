/* SPDX-License-Identifier: GPL-3.0-only */
/* Actual SDK sockets: the server fixture gates only A's reconnect upgrade. */
#include "../src/core.c"
#include <assert.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
struct owner_result {int called,error;};
static void owner_done(void *arg,int error,int status,void *data,size_t n,const stqr_info *info) {
    struct owner_result *r=arg;(void)status;(void)n;(void)info;r->called++;r->error=error;stqr_free(data);
}
static void *owner_wait(void *arg) {assert(!stqr_owner_reconnect_wait(arg));return NULL;}
int main(void) {
    stqr_client *c=NULL;stqr_id bucket;stqr_object_id object={{7}};stqr_request_owner a,b;
    stqr_owner_reconnect *attempt=NULL,*duplicate=NULL;pthread_t worker;
    assert(!stqr_parse_id(getenv("STQR_TEST_BUCKET"),&bucket));
    assert(!stqr_dial(&c,getenv("STQR_OWNER_A"),getenv("STQR_TEST_USER"),getenv("STQR_TEST_PASSWORD"),bucket,"fs",3000));
    assert(!stqr_current_owner(c,&a));struct sq_channel *owner_a=c->active;
    assert(!select_endpoint(c,getenv("STQR_OWNER_B")));assert(!stqr_current_owner(c,&b));
    stqr_set_accepted_references(c,1);
    stqr_id subscription={{3}};stqr_u64 cursor=0;stqr_info info;void *data=NULL;size_t size=0;
    stqr_options seed={0};assert(!stqr_request_id(&seed.request_id));int seederr=stqr_put(c,object,NULL,0,&seed,&info);if(seederr)fprintf(stderr,"seed error %d status %d\n",seederr,stqr_status(c));assert(!seederr);
    assert(!stqr_subscribe(c,object,subscription,0,0,0,NULL,&data,&size,&info,&cursor));stqr_free(data);
    struct sq_channel *owner_b=c->active;struct stqr_socket *b_socket=c->socket;
    stqr_transport_scope b_scope={c->scope_client,c->scope_session};
    struct owner_result result={0};stqr_options options={.accepted=1};stqr_transport_scope completed_scope={0};assert(!stqr_request_id(&options.request_id));
    assert(!stqr_cas_scoped_async(c,object,1,0,NULL,0,"owner-b",7,&options,&completed_scope,owner_done,&result));
    load_channel(c,owner_a);broken(c);
    assert(!stqr_owner_reconnect_begin(c,&a,&attempt)&&attempt);
    assert(!stqr_owner_reconnect_begin(c,&a,&duplicate)&&duplicate);
    assert(!pthread_create(&worker,NULL,owner_wait,attempt));
    puts("A_WAIT_STARTED");fflush(stdout);
    assert(getchar()=='g'); /* Go observed A's blocked HTTP upgrade. */
    load_channel(c,owner_b);
    for(unsigned i=0;i<100&&!result.called;i++)assert(stqr_poll(c,10)>=0);
    assert(result.called==1&&!result.error&&c->socket==b_socket&&!stqr_uncertain_pending(c));
    assert(stqr_subscription_scope_matches(c,subscription,&b_scope));
    assert(completed_scope.session==b_scope.session);
    puts("B_PROGRESS_WITH_A_BLOCKED");fflush(stdout);
    assert(!pthread_join(worker,NULL));
    assert(!stqr_owner_reconnect_finish(c,attempt));
    assert(c->active==owner_b&&c->socket==b_socket&&owner_a->socket);
    struct stqr_socket *new_a=owner_a->socket;
    assert(!stqr_owner_reconnect_wait(duplicate));
    assert(!stqr_owner_reconnect_finish(c,duplicate));
    assert(owner_a->socket==new_a&&c->socket==b_socket&&stqr_subscription_scope_matches(c,subscription,&b_scope));
    stqr_request_owner invalid=a;invalid.owner++;stqr_owner_reconnect *none=NULL;
    assert(!stqr_owner_reconnect_begin(c,&invalid,&none)&&!none); /* B is already healthy. */
    invalid.client.bytes[0]^=1;assert(stqr_owner_reconnect_begin(c,&invalid,&none)==-ESTALE);
    assert(!stqr_sync(c));stqr_close(c);
    puts("C_OWNER_RECONNECT_PASS two_owners blocked_A_live_B duplicate_install");return 0;
}
