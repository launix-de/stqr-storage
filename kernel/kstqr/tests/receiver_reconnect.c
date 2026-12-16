/* SPDX-License-Identifier: GPL-3.0-only */
#define _GNU_SOURCE
#include <assert.h>
#include <pthread.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#include <stdatomic.h>
#include <unistd.h>
typedef uint64_t u64;typedef struct{unsigned char bytes[16];}stqr_id;typedef struct{stqr_id client;u64 owner;}stqr_request_owner;
struct work_struct{void(*fn)(struct work_struct*);atomic_bool queued;pthread_t thread;bool started;};
struct mutex{pthread_mutex_t native;};
typedef struct{bool nonblocking_owners;stqr_request_owner failed;unsigned active,polls;}stqr_client;
struct ks_fs;struct ks_rpc{struct ks_fs*fs;struct ks_owner_dial*dials;struct mutex lock;stqr_client*client;struct work_struct receive,reconnect;stqr_request_owner reconnect_owner;bool reconnect_scheduled,reconnect_stopping,receive_started;u64 reconnect_epoch;};
#define KS_RPC_SLOTS 1
struct ks_fs{bool stopping;struct ks_rpc rpc[KS_RPC_SLOTS];};
typedef struct{u64 owner;}stqr_owner_reconnect;
#define container_of(ptr,type,member) ((type*)((char*)(ptr)-offsetof(type,member)))
#define READ_ONCE(x) __atomic_load_n(&(x),__ATOMIC_ACQUIRE)
#define INIT_WORK(w,f) do{(w)->fn=(f);atomic_store(&(w)->queued,false);}while(0)
#define min(a,b) ((a)<(b)?(a):(b))
#define current 0
static struct ks_rpc*active_rpc;static _Thread_local bool receiver_running;static bool drop,progress;static atomic_bool removed,stopped;static unsigned began,installed,cancelled,cache_ready,stream_remaining;static atomic_uint cancel_order;
static pthread_mutex_t gate=PTHREAD_MUTEX_INITIALIZER;static pthread_cond_t changed=PTHREAD_COND_INITIALIZER;static bool waiting,release_dial,gap_enabled,gap_entered,release_gap;
static void mutex_lock(struct mutex*m){assert(!pthread_mutex_lock(&m->native));}static void mutex_unlock(struct mutex*m){assert(!pthread_mutex_unlock(&m->native));if(receiver_running&&gap_enabled&&m==&active_rpc->lock){pthread_mutex_lock(&gate);gap_entered=true;pthread_cond_broadcast(&changed);while(!release_gap)pthread_cond_wait(&changed,&gate);pthread_mutex_unlock(&gate);}}
static void ks_queue_fence_work(struct work_struct*w){assert(!atomic_exchange(&w->queued,true));}
static void cancel_work_sync(struct work_struct*w){assert(removed);assert(w==(atomic_fetch_add(&cancel_order,1)==0?&active_rpc->receive:&active_rpc->reconnect));atomic_store(&w->queued,false);if(w->started){assert(!pthread_join(w->thread,NULL));w->started=false;}}
static int stqr_poll(stqr_client*c,unsigned timeout){(void)timeout;c->polls++;if(stream_remaining){stream_remaining--;return 1;}if(drop){drop=false;return-ECONNRESET;}if(!progress){progress=true;return 1;}return 0;}
static int stqr_failed_owner(stqr_client*c,stqr_request_owner*out){*out=c->failed;return out->owner?0:-ENOENT;}
static int stqr_current_owner(stqr_client*c,stqr_request_owner*out){out->owner=c->active;return 0;}
static void stqr_set_readable_handler(stqr_client*c,void(*fn)(void*),void*arg){(void)c;(void)arg;if(!fn)removed=true;}
static int fatal_signal_pending(int task){(void)task;return 0;}
static bool ks_transport_retryable(stqr_client*c,int error){(void)c;(void)error;return false;}
static void msleep(unsigned ms){(void)ms;assert(false);}
static int stqr_owner_reconnect_begin(stqr_client*c,const stqr_request_owner*owner,stqr_owner_reconnect**out){(void)c;assert(owner->owner==1);*out=calloc(1,sizeof(**out));assert(*out);(*out)->owner=owner->owner;began++;return 0;}
static int stqr_owner_reconnect_wait(stqr_owner_reconnect*p){assert(!receiver_running&&p->owner==1);assert(!pthread_mutex_trylock(&active_rpc->lock.native));pthread_mutex_unlock(&active_rpc->lock.native);pthread_mutex_lock(&gate);waiting=true;pthread_cond_broadcast(&changed);while(!release_dial)pthread_cond_wait(&changed,&gate);pthread_mutex_unlock(&gate);return 0;}
static int stqr_owner_reconnect_finish(stqr_client*c,stqr_owner_reconnect*p){assert(p->owner==1&&c->active==2);installed++;free(p);return 0;}
static void stqr_owner_reconnect_cancel(stqr_owner_reconnect*p){cancelled++;free(p);}
static void ks_cache_reconnected(struct ks_fs*f){assert(f==active_rpc->fs);cache_ready++;}
/* Old receive path calls this inline: it must fail before a simulated dial. */
int ks_reconnect_wait(struct ks_fs*,stqr_client*);
struct completion { bool ready; };
static bool joined;
#define sq_alloc(n) calloc(1,n)
#define sq_free free
static void init_completion(struct completion *c) { c->ready = false; }
static void complete_all(struct completion *c) {
	pthread_mutex_lock(&gate);
	c->ready = true;
	pthread_cond_broadcast(&changed);
	pthread_mutex_unlock(&gate);
}
static int wait_for_completion_killable(struct completion *c) {
	pthread_mutex_lock(&gate);
	joined = true;
	pthread_cond_broadcast(&changed);
	while (!c->ready) pthread_cond_wait(&changed, &gate);
	pthread_mutex_unlock(&gate);
	return 0;
}
#include "receiver_actual.h"
static void*run_work(void*arg){struct work_struct*w=arg;atomic_store(&w->queued,false);receiver_running=w==&active_rpc->receive;w->fn(w);receiver_running=false;return NULL;}
static void start_work(struct work_struct*w){assert(atomic_load(&w->queued));w->started=true;assert(!pthread_create(&w->thread,NULL,run_work,w));}
static void receive(struct ks_rpc*r){atomic_store(&r->receive.queued,false);receiver_running=true;r->receive.fn(&r->receive);receiver_running=false;}
static void fixture(struct ks_fs*f,stqr_client*c){memset(f,0,sizeof(*f));memset(c,0,sizeof(*c));active_rpc=&f->rpc[0];active_rpc->client=c;assert(!pthread_mutex_init(&active_rpc->lock.native,NULL));began=installed=cancelled=cache_ready=cancel_order=stream_remaining=0;waiting=release_dial=gap_enabled=gap_entered=release_gap=drop=progress=receiver_running=false;removed=stopped=false;c->active=2;c->failed.owner=1;ks_rpc_start(active_rpc,f);atomic_store(&active_rpc->receive.queued,false);}
static void finish_dial(void){pthread_mutex_lock(&gate);release_dial=true;pthread_cond_broadcast(&changed);pthread_mutex_unlock(&gate);}
static void*stop_rpc(void*arg){ks_rpc_stop(arg);stopped=true;return NULL;}
static void blocked_A_healthy_B(bool stop){struct ks_fs f;stqr_client c;fixture(&f,&c);struct ks_rpc*r=active_rpc;drop=true;receive(r);assert(r->reconnect_scheduled&&atomic_load(&r->reconnect.queued)&&!began);start_work(&r->reconnect);pthread_mutex_lock(&gate);while(!waiting)pthread_cond_wait(&changed,&gate);pthread_mutex_unlock(&gate);
 progress=false;receive(r);assert(progress&&c.polls>=2&&!installed);/* B completes while A is waiting. */
 c.failed.owner=2;drop=true;receive(r);assert(r->reconnect_owner.owner==1&&r->reconnect_scheduled);/* Do not overwrite ticket. */
 if(stop){pthread_t stopper;assert(!pthread_create(&stopper,NULL,stop_rpc,r));
  /* cancel_work_sync has reached the running reconnect; it cannot return
   * until the independent dial finishes and releases its owned socket. */
  while(atomic_load(&cancel_order)<2) { struct timespec pause={.tv_nsec=1000000};nanosleep(&pause,NULL); }
  assert(removed&&!stopped);finish_dial();assert(!pthread_join(stopper,NULL));assert(stopped);
 }else{finish_dial();assert(!pthread_join(r->reconnect.thread,NULL));r->reconnect.started=false;ks_rpc_stop(r);}
 assert(!r->reconnect_scheduled);assert(stop?(cancelled==1&&!installed&&!cache_ready):(!cancelled&&installed==1&&cache_ready==1));unsigned before=c.polls;receive(r);ks_rpc_readable(r);assert(c.polls==before&&!atomic_load(&r->receive.queued)&&cancel_order==2);pthread_mutex_destroy(&r->lock.native);}
static void queued_stop(void){struct ks_fs f;stqr_client c;fixture(&f,&c);drop=true;receive(active_rpc);assert(active_rpc->reconnect_scheduled);ks_rpc_stop(active_rpc);assert(!began&&!atomic_load(&active_rpc->reconnect.queued)&&removed&&cancel_order==2);pthread_mutex_destroy(&active_rpc->lock.native);}
static void*submit_independent(void*arg){struct ks_rpc*r=arg;mutex_lock(&r->lock);assert(stream_remaining>0);mutex_unlock(&r->lock);return NULL;}
static void sustained_stream_fairness(void){struct ks_fs f;stqr_client c;fixture(&f,&c);stream_remaining=64;receive(active_rpc);assert(stream_remaining>0);assert(atomic_load(&active_rpc->receive.queued));pthread_t submitter;assert(!pthread_create(&submitter,NULL,submit_independent,active_rpc));assert(!pthread_join(submitter,NULL));assert(c.polls==1&&stream_remaining==63);while(atomic_load(&active_rpc->receive.queued))receive(active_rpc);assert(!stream_remaining&&c.polls==66);ks_rpc_stop(active_rpc);pthread_mutex_destroy(&active_rpc->lock.native);}
static void stop_during_self_requeue(void){struct ks_fs f;stqr_client c;fixture(&f,&c);stream_remaining=1;gap_enabled=true;atomic_store(&active_rpc->receive.queued,true);start_work(&active_rpc->receive);pthread_mutex_lock(&gate);while(!gap_entered)pthread_cond_wait(&changed,&gate);pthread_mutex_unlock(&gate);pthread_t stopper;assert(!pthread_create(&stopper,NULL,stop_rpc,active_rpc));while(!atomic_load(&cancel_order)){struct timespec pause={.tv_nsec=1000000};nanosleep(&pause,NULL);}assert(removed&&!stopped);pthread_mutex_lock(&gate);release_gap=true;pthread_cond_broadcast(&changed);pthread_mutex_unlock(&gate);assert(!pthread_join(stopper,NULL));assert(stopped&&cancel_order==2&&!atomic_load(&active_rpc->receive.queued));pthread_mutex_destroy(&active_rpc->lock.native);}
static void *join_dial(void *arg) {
	struct ks_rpc *r = arg;
	mutex_lock(&r->lock);
	assert(!ks_reconnect_owner_wait(r->fs, r, &r->reconnect_owner));
	mutex_unlock(&r->lock);
	return NULL;
}
static void shared_dial(void) {
	alarm(10);
	struct ks_fs f;
	stqr_client c;
	pthread_t reader;
	fixture(&f, &c);
	struct ks_rpc *r = active_rpc;
	drop = true;
	receive(r);
	start_work(&r->reconnect);
	pthread_mutex_lock(&gate);
	while (!waiting) pthread_cond_wait(&changed, &gate);
	assert(!pthread_create(&reader, NULL, join_dial, r));
	while (!joined) pthread_cond_wait(&changed, &gate);
	assert(began == 1);
	pthread_mutex_unlock(&gate);
	finish_dial();
	assert(!pthread_join(reader, NULL));
	ks_rpc_stop(r);
	assert(installed == 1 && cache_ready == 1 && !r->dials);
	pthread_mutex_destroy(&r->lock.native);
	alarm(0);
}
int main(void){sustained_stream_fairness();shared_dial();stop_during_self_requeue();blocked_A_healthy_B(false);blocked_A_healthy_B(true);queued_stop();puts("KSTQR_RECEIVER_RECONNECT_PASS healthy_B_polling stable_ticket queued_and_running_stop");return 0;}
