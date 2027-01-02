/* SPDX-License-Identifier: GPL-3.0-only */
#include <assert.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>
#include <errno.h>
typedef uint8_t u8;typedef uint64_t u64;
typedef struct{u8 bytes[16];}stqr_id;typedef struct{u8 bytes[32];}stqr_object_id;
typedef struct{stqr_id client;u64 session;}stqr_transport_scope;
typedef struct{stqr_id client;u64 owner;}stqr_request_owner;
typedef struct{u64 length;stqr_id runtime;}stqr_info;
typedef struct{stqr_id request_id;int accepted,absent;}stqr_options;
struct mutex{bool held;};struct completion{bool done;};
struct ks_async_result{void*client;stqr_request_owner owner;struct completion done;int error,status;void*data;size_t length;stqr_info info;};
struct cached_inode{stqr_object_id id;stqr_id subscription;bool valid,ready,early,loading;size_t size;void*raw;stqr_info info;u64 cursor;};
typedef struct{bool capable,live;stqr_id nonce;u64 binding;stqr_request_owner failed_owner;}stqr_client;
struct ks_fs;struct ks_rpc{struct mutex lock;bool receive_started;u64 reconnect_epoch;stqr_client*client;};
struct ks_cache{struct mutex lock;bool shared,available;stqr_client*client;struct cached_inode entry;};
struct ks_fs{struct ks_cache*cache;struct ks_rpc rpc;bool readonly,references;unsigned rpc_cas,forgets;};
static void mutex_lock(struct mutex*m){assert(!m->held);m->held=true;}static void mutex_unlock(struct mutex*m){assert(m->held);m->held=false;}
static struct cached_inode*find(struct ks_cache*c,stqr_object_id id){return memcmp(c->entry.id.bytes,id.bytes,32)?NULL:&c->entry;}
static int stqr_subscription_ordered(stqr_client*c,stqr_id sid){(void)sid;return c->capable&&c->live;}
static int stqr_subscription_scope_matches(stqr_client*c,stqr_id sid,const stqr_transport_scope*s){return stqr_subscription_ordered(c,sid)&&s->session&&s->session==c->binding&&!memcmp(s->client.bytes,c->nonce.bytes,16);}
struct ks_notify_writer { struct { void *next; } link; };
#define ks_notify_complete(f, writer, success, before, before_size, after, after_size) assert(0)
#include "ordered_cache_actual.h"
static struct ks_fs*active;static unsigned mode;static char current='B';
static struct ks_rpc*ks_rpc_lock(struct ks_fs*f,stqr_object_id id){(void)id;mutex_lock(&f->rpc.lock);return &f->rpc;}
static void ks_cache_forget(struct ks_fs*f,stqr_object_id id){(void)id;f->forgets++;f->cache->entry.valid=false;}
#define atomic64_inc(p) (++*(p))
#define sq_free(p) ((void)(p))
static void init_completion(struct completion*c){c->done=false;}static void wait_for_completion(struct completion*c){assert(c->done);}
static int stqr_request_id(stqr_id*id){memset(id,1,sizeof(*id));return 0;}
static void ks_async_completed(void*arg,int error,int status,void*data,size_t n,const stqr_info*info){struct ks_async_result*r=arg;r->error=error;r->status=status;r->data=data;r->length=n;if(info)r->info=*info;r->done.done=true;}
static int stqr_cas_scoped_async(stqr_client*c,stqr_object_id id,unsigned whole,u64 off,const void*expected,size_t en,const void*next,size_t nn,const stqr_options*o,stqr_transport_scope*scope,void(*cb)(void*,int,int,void*,size_t,const stqr_info*),void*arg){
 (void)id;(void)whole;(void)off;(void)expected;(void)en;(void)next;(void)o;assert(nn==1);
 if(mode==0||mode==3||mode==4||mode==5)assert(active->forgets==0);
 memset(scope,0,sizeof(*scope));if(c->capable&&mode!=3){scope->client=c->nonce;scope->session=mode==1?2:1;}
 if(mode==0){current='A';active->cache->entry.cursor=2;current='B';active->cache->entry.cursor=3;}
 if(mode==4){current='C';active->cache->entry.cursor=4;}
 if(mode==5)c->binding=2;
 stqr_info info={.length=1};cb(arg,mode==6?-EAGAIN:0,mode==6?412:200,NULL,0,&info);return 0;
}
static int stqr_cas(stqr_client*c,stqr_object_id id,unsigned w,u64 off,const void*e,size_t en,const void*n,size_t nn,const stqr_options*o,stqr_info*i){(void)c;(void)id;(void)w;(void)off;(void)e;(void)en;(void)n;(void)nn;(void)o;i->length=1;return 0;}
static unsigned stqr_uncertain_pending(stqr_client*c){(void)c;return 0;}
static int stqr_reconcile_cas_async(stqr_client*c,stqr_id id,void(*cb)(void*,int,int,void*,size_t,const stqr_info*),void*arg){(void)c;(void)id;(void)cb;(void)arg;assert(false);return -EIO;}
static int stqr_status(stqr_client*c){(void)c;return 200;}
static bool ks_transport_retryable(stqr_client*c,int e){(void)c;(void)e;return false;}
static int ks_rpc_retry(struct ks_fs*f,struct ks_rpc*r,u64 ep,int status){(void)f;(void)r;(void)ep;(void)status;assert(false);return-EIO;}
static int get_object_locked(struct ks_fs*f,struct ks_rpc*r,stqr_object_id id,void**b,size_t*n,stqr_info*i){(void)f;(void)r;(void)id;(void)b;(void)n;(void)i;assert(false);return-EIO;}
#include "ordered_cas_actual.h"
static void run(unsigned which,unsigned expected_forgets){
 stqr_client client={.capable=true,.live=true,.nonce={{71}},.binding=1};struct ks_cache cache={.shared=true,.available=true,.client=&client};
 struct ks_fs fs={.cache=&cache,.references=true};fs.rpc.receive_started=true;fs.rpc.client=&client;cache.entry=(struct cached_inode){.id={{9}},.subscription={{7}},.valid=true,.ready=true,.size=1,.raw=&current,.info={.length=1},.cursor=1};
 current='B';active=&fs;mode=which;if(which==2)client.capable=false;if(which==7)cache.entry.early=true;if(which==8)cache.entry.loading=true;if(which==9)fs.rpc.receive_started=false;
 int err=cas_object(&fs,cache.entry.id,"B",1,"A",1,false);assert(err==(which==6?-EAGAIN:0));assert(fs.forgets==expected_forgets);if(!expected_forgets)assert(cache.entry.valid&&current=='B'&&cache.entry.cursor==3);
}
int main(void){run(0,0);run(1,1);run(2,2);run(3,1);run(4,1);run(5,1);run(6,1);run(7,2);run(8,2);run(9,2);puts("KSTQR_ORDERED_CAS_CACHE_PASS same_fifo=1 cross_owner_ABA_rejected=1 no_cap_loss_reuse_early_loading_failure_legacy=1");return 0;}
