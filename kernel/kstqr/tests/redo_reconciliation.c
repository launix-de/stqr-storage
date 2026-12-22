/* SPDX-License-Identifier: GPL-3.0-only */
#include <assert.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <errno.h>
#include <string.h>
typedef uint64_t u64;typedef struct{unsigned char bytes[16];}stqr_id;typedef struct{unsigned char bytes[32];}stqr_object_id;
typedef struct{stqr_id client;u64 owner;}stqr_request_owner;
typedef struct{stqr_id request_id;bool absent;}stqr_options;
typedef struct{stqr_request_owner failed_owner;}stqr_client;
struct completion{bool done;};struct mutex{bool held;};
struct ks_async_result{stqr_client*client;stqr_request_owner owner;struct completion done;int error,status;void*data;};
struct ks_rpc{struct mutex lock;stqr_client*client;u64 reconnect_epoch;};struct ks_fs{struct ks_rpc rpc;};
static unsigned mode,put_calls,ranges,proofs,reconnects,resources;
static void mutex_lock(struct mutex*m){assert(!m->held);m->held=true;}static void mutex_unlock(struct mutex*m){assert(m->held);m->held=false;}
static struct ks_rpc*ks_rpc_lock(struct ks_fs*f,stqr_object_id id){(void)id;mutex_lock(&f->rpc.lock);return &f->rpc;}
static void init_completion(struct completion*c){c->done=false;}static void wait_for_completion(struct completion*c){assert(c->done);}
static void ks_async_completed(void*arg,int error,int status,void*data,size_t n,const void*info){struct ks_async_result*r=arg;(void)n;(void)info;r->error=error;r->status=status;r->data=data;r->owner.owner=7;r->done.done=true;}
typedef void(*cb_t)(void*,int,int,void*,size_t,const void*);
static int stqr_put_result_async(stqr_client*c,stqr_object_id id,const void*d,size_t n,const stqr_options*o,cb_t cb,void*arg){(void)c;(void)id;(void)d;(void)n;(void)o;put_calls++;if(mode==0&&put_calls==1)return-ENOBUFS;if(mode==2&&put_calls==1)return-EINPROGRESS;cb(arg,put_calls==1&&mode!=0?-EINPROGRESS:0,0,NULL,0,NULL);return 0;}
static int stqr_cas_async(stqr_client*c,stqr_object_id id,unsigned whole,u64 off,const void*e,size_t en,const void*d,size_t n,const stqr_options*o,cb_t cb,void*arg){(void)whole;(void)off;(void)e;(void)en;return stqr_put_result_async(c,id,d,n,o,cb,arg);}
static int stqr_put_range_result_async(stqr_client*c,stqr_object_id id,u64 off,const void*d,size_t n,const stqr_options*o,cb_t cb,void*arg){(void)off;ranges++;return stqr_put_result_async(c,id,d,n,o,cb,arg);}
static int stqr_reconcile_cas_async(stqr_client*c,stqr_id id,cb_t cb,void*arg){(void)c;assert(id.bytes[0]==42);proofs++;if(mode==4)return-ESTALE;cb(arg,mode==5?-EAGAIN:0,mode==5?412:200,NULL,0,NULL);return 0;}
static bool ks_transport_retryable(stqr_client*c,int e){(void)c;return e==-EINPROGRESS||e==-ENOBUFS||e==-ENOTCONN;}
static int ks_rpc_retry(struct ks_fs*f,struct ks_rpc*r,u64 epoch,int status){(void)f;(void)epoch;assert(r->lock.held);if(status==-ENOBUFS){resources++;return 0;}assert(r->client->failed_owner.owner==7||mode==2);reconnects++;return mode==6?-EINTR:0;}
#define sq_free(p) ((void)(p))
#include "redo_actual.h"
static void run(unsigned m){stqr_client client={0};struct ks_fs fs={.rpc={.client=&client}};struct ks_edit_completion job={.full=m!=3,.payload=m==7,.options={.request_id={{42}}}};mode=m;put_calls=ranges=proofs=reconnects=resources=0;int e=edit_submit(&fs,&job);if(!e)e=edit_wait(&fs,&job);
 if(m==0){assert(!e&&put_calls==2&&!proofs&&resources==1&&!reconnects);}
 else if(m==3){assert(e==-ESTALE&&ranges==1&&put_calls==1&&!proofs&&reconnects==1);}
 else if(m==4){assert(e==-ESTALE&&put_calls==1&&proofs==1&&reconnects==1);}
 else if(m==5){assert(e==-EAGAIN&&job.result.status==412&&put_calls==1&&proofs==1);}
 else if(m==7){assert(e==-ESTALE&&put_calls==1&&!proofs&&reconnects==1);}
 else if(m==6){assert(e==-EINTR&&put_calls==1&&!proofs);}
 else {assert(!e&&put_calls==1&&proofs==1&&reconnects==1);}
 assert(!fs.rpc.lock.held);
}
int main(void){for(unsigned m=0;m<8;m++)run(m);printf("KSTQR_REDO_RECONCILIATION_PASS no_blind_put owner_bound ENOBUFS_same_id range_unknown_closed\n");return 0;}
