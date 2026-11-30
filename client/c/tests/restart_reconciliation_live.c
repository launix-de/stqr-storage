/* SPDX-License-Identifier: GPL-3.0-only */
/* SAME actual client survives two daemon close/reopen cuts. No fake identity. */
#include "../src/core.c"
#include <assert.h>
#include <stdio.h>
#include <stdlib.h>
struct live_result{int done,error;};
static void live_done(void*arg,int error,int status,void*data,size_t n,const stqr_info*info){struct live_result*r=arg;(void)status;(void)n;(void)info;r->done++;r->error=error;stqr_free(data);}
static void live_poll(stqr_client*c,struct live_result*r){for(unsigned i=0;i<200&&!r->done;i++)assert(stqr_poll(c,10)>=0);assert(r->done==1);}
static void reconnect_one(stqr_client*c,stqr_request_owner owner){stqr_owner_reconnect*p=NULL;assert(!stqr_owner_reconnect_begin(c,&owner,&p)&&p);assert(!stqr_owner_reconnect_wait(p));assert(!stqr_owner_reconnect_finish(c,p));}
int main(void){
 setvbuf(stdout,NULL,_IONBF,0);stqr_client*c=NULL;stqr_id bucket;stqr_request_owner owner;
 assert(!stqr_parse_id(getenv("STQR_TEST_BUCKET"),&bucket));
 assert(!stqr_dial(&c,getenv("STQR_TEST_URL"),getenv("STQR_TEST_USER"),getenv("STQR_TEST_PASSWORD"),bucket,"fs",3000));
 stqr_set_accepted_references(c,1);assert(!stqr_current_owner(c,&owner));
 stqr_id first_process=c->process_boot,epoch=c->write_epoch;stqr_object_id object={{111}};
 stqr_options options={.accepted=1};assert(!stqr_request_id(&options.request_id));struct live_result original={0},proof={0},fence={0};
 assert(!stqr_cas_async(c,object,1,0,"before",6,"after",5,&options,live_done,&original));
 puts("MUTATION_SENT");assert(getchar()=='d');broken(c);assert(original.done==1&&original.error==-EINPROGRESS&&stqr_uncertain_pending(c)==1);
 puts("DISCONNECTED_1");assert(getchar()=='r');reconnect_one(c,owner);
 assert(memcmp(first_process.bytes,c->process_boot.bytes,16)&&!memcmp(epoch.bytes,c->write_epoch.bytes,16)&&c->write_epoch_resumed);
 assert(!stqr_reconcile_cas_async(c,options.request_id,live_done,&proof));live_poll(c,&proof);
 assert(!proof.error&&stqr_uncertain_pending(c)==1&&!unknown_blocks(c));
 puts("PROVED_CURRENT_STATE");assert(getchar()=='d');broken(c);
 puts("DISCONNECTED_2");assert(getchar()=='r');reconnect_one(c,owner);
 assert(!stqr_connection_sync_async(c,live_done,&fence));live_poll(c,&fence);
 assert(!fence.error&&!stqr_uncertain_pending(c)&&!any_lost(c));
 void*data=NULL;size_t n=0;stqr_info info;assert(!stqr_get(c,object,&data,&n,&info)&&n==5&&!memcmp(data,"after",5));stqr_free(data);
 stqr_close(c);puts("C_LIVE_RESTART_RECONCILIATION_PASS two_actual_daemon_restarts same_client explicit_sync");return 0;
}
