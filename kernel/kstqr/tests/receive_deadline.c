/* SPDX-License-Identifier: GPL-3.0-only */
/* Executes the actual port timer/cancel/disconnect functions with deterministic
 * timer shims. No networking, sleeps, wall-clock deadline or new workqueue. */
#define _POSIX_C_SOURCE 200809L
#include <assert.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stddef.h>
#include <stdio.h>
#include <stdlib.h>
#define SHUT_RDWR 2
struct timer_list { unsigned long due; int pending,running; pthread_mutex_t lock; pthread_cond_t done; };
struct sock { pthread_rwlock_t sk_callback_lock; };
struct socket {struct sock *sk;};
struct stqr_socket {struct socket *sock;void *udp;struct timer_list receive_deadline;void(*ready)(void *);void *ready_arg;};
static unsigned long jiffies;
static atomic_int freed,shutdowns,notices,delete_done;
#define timer_container_of(var,timer,field) ((struct stqr_socket *)((char *)(timer)-offsetof(struct stqr_socket,field)))
#define from_timer(var,timer,field) timer_container_of(var,timer,field)
#define KERNEL_VERSION(major,minor,patch) (((major)<<16)|((minor)<<8)|(patch))
#ifndef LINUX_VERSION_CODE
#define LINUX_VERSION_CODE KERNEL_VERSION(7,0,0)
#endif
static unsigned long msecs_to_jiffies(unsigned n){return (n+9)/10;}
static void mod_timer(struct timer_list *t,unsigned long due){assert(!pthread_mutex_lock(&t->lock));t->due=due;t->pending=1;assert(!pthread_mutex_unlock(&t->lock));}
static void timer_delete_sync(struct timer_list *t){assert(!pthread_mutex_lock(&t->lock));t->pending=0;while(t->running)assert(!pthread_cond_wait(&t->done,&t->lock));assert(!pthread_mutex_unlock(&t->lock));}
#define read_lock_bh(lock) assert(!pthread_rwlock_rdlock(lock))
#define read_unlock_bh(lock) assert(!pthread_rwlock_unlock(lock))
static void sq_set_readable(struct stqr_socket *s,void(*fn)(void*),void *arg){assert(!pthread_rwlock_wrlock(&s->sock->sk->sk_callback_lock));s->ready=fn;s->ready_arg=arg;assert(!pthread_rwlock_unlock(&s->sock->sk->sk_callback_lock));}
static void kernel_sock_shutdown(struct socket *s,int how){(void)s;assert(how==SHUT_RDWR);atomic_fetch_add(&shutdowns,1);}
static void sock_release(struct socket *s){assert(!pthread_rwlock_destroy(&s->sk->sk_callback_lock));free(s->sk);free(s);}
static void kfree(struct stqr_socket *s){assert(!s->receive_deadline.running);assert(!s->receive_deadline.pending);assert(!pthread_cond_destroy(&s->receive_deadline.done));assert(!pthread_mutex_destroy(&s->receive_deadline.lock));atomic_fetch_add(&freed,1);free(s);}
static void udp_close(void *udp){assert(!udp);}
#include "receive_timer_actual.h"
struct gate {pthread_mutex_t lock;pthread_cond_t changed;int entered,release;};
static void ready(void *arg){struct gate *g=arg;atomic_fetch_add(&notices,1);assert(!pthread_mutex_lock(&g->lock));g->entered=1;assert(!pthread_cond_broadcast(&g->changed));while(!g->release)assert(!pthread_cond_wait(&g->changed,&g->lock));assert(!pthread_mutex_unlock(&g->lock));}
static struct stqr_socket *fresh(void){struct stqr_socket *s=calloc(1,sizeof(*s));assert(s);s->sock=calloc(1,sizeof(*s->sock));assert(s->sock);s->sock->sk=calloc(1,sizeof(*s->sock->sk));assert(s->sock->sk);assert(!pthread_rwlock_init(&s->sock->sk->sk_callback_lock,NULL));assert(!pthread_mutex_init(&s->receive_deadline.lock,NULL));assert(!pthread_cond_init(&s->receive_deadline.done,NULL));return s;}
static void *fire(void *arg){struct stqr_socket *s=arg;struct timer_list *t=&s->receive_deadline;assert(!pthread_mutex_lock(&t->lock));assert(t->pending);t->pending=0;t->running=1;assert(!pthread_mutex_unlock(&t->lock));sq_receive_timer(t);assert(!pthread_mutex_lock(&t->lock));t->running=0;assert(!pthread_cond_broadcast(&t->done));assert(!pthread_mutex_unlock(&t->lock));return NULL;}
static void *destroy(void *arg){sq_disconnect(arg);atomic_store(&delete_done,1);return NULL;}
int main(void){
 struct stqr_socket *s=fresh();unsigned long progress_ms=1009;jiffies=progress_ms/10;sq_receive_deadline(s,20);assert(s->receive_deadline.pending&&s->receive_deadline.due*10>=progress_ms+20);progress_ms=1199;jiffies=progress_ms/10;sq_receive_deadline(s,20);assert(s->receive_deadline.due*10>=progress_ms+20);sq_receive_deadline(s,0);assert(!s->receive_deadline.pending&&!atomic_load(&notices));
 struct gate g={.lock=PTHREAD_MUTEX_INITIALIZER,.changed=PTHREAD_COND_INITIALIZER};s->ready=ready;s->ready_arg=&g;sq_receive_deadline(s,20);pthread_t firing,deleting;assert(!pthread_create(&firing,NULL,fire,s));
 assert(!pthread_mutex_lock(&g.lock));while(!g.entered)assert(!pthread_cond_wait(&g.changed,&g.lock));assert(!pthread_mutex_unlock(&g.lock));
 assert(atomic_load(&notices)==1);assert(!pthread_create(&deleting,NULL,destroy,s));
 /* Verify cancellation is actually waiting on the running timer, without a
  * timing assertion: the timer remains running while its ready callback gates. */
 assert(!pthread_mutex_lock(&s->receive_deadline.lock));assert(s->receive_deadline.running);assert(!atomic_load(&freed));assert(!pthread_mutex_unlock(&s->receive_deadline.lock));
 assert(!pthread_mutex_lock(&g.lock));g.release=1;assert(!pthread_cond_broadcast(&g.changed));assert(!pthread_mutex_unlock(&g.lock));assert(!pthread_join(firing,NULL));assert(!pthread_join(deleting,NULL));assert(atomic_load(&delete_done)&&atomic_load(&freed)==1&&atomic_load(&shutdowns)==1);
 assert(!pthread_cond_destroy(&g.changed));assert(!pthread_mutex_destroy(&g.lock));
 /* Readable-handler removal makes a later wake a no-op, never a stale call. */
 s=fresh();sq_receive_deadline(s,20);sq_receive_timer(&s->receive_deadline);assert(atomic_load(&notices)==1);sq_disconnect(s);assert(atomic_load(&freed)==2);
 puts("KSTQR_RECEIVE_DEADLINE_PASS existing_ready_only progress_refresh cancel_before_free");return 0;
}
