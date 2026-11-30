// SPDX-License-Identifier: GPL-3.0-only
#define _GNU_SOURCE
#include <pthread.h>
#include <stddef.h>
#include <stdio.h>
#include <stdlib.h>
#include <stdbool.h>
#include <string.h>
#include <stdint.h>
#include <errno.h>
#include <time.h>
#include <sys/types.h>
#define IOCB_NOWAIT 1
#define IOCB_DIRECT 2
#define EIOCBQUEUED 529
#define GFP_KERNEL 0
#define min_t(t,a,b) ((t)(a)<(t)(b)?(t)(a):(t)(b))
#define container_of(p,t,m) ((t*)((char*)(p)-offsetof(t,m)))
#define kzalloc(n,f) calloc(1,n)
#define kfree free
#define sq_alloc malloc
#define sq_free free
struct work_struct {void (*fn)(struct work_struct*);struct work_struct *next;};
struct workqueue_struct {pthread_mutex_t mu;pthread_cond_t cv;struct work_struct *head,*tail;};
struct ks_fs {struct workqueue_struct *read_queue,*write_queue;};
struct super_block {void *s_fs_info;};
struct inode {struct super_block *i_sb;};
struct file {struct inode *i;};
struct kiocb {unsigned ki_flags;struct file *ki_filp;long ki_pos;void (*ki_complete)(struct kiocb*,ssize_t);};
struct iov_iter {void *data;size_t n;};
struct kvec {void *iov_base;size_t iov_len;};
#define ITER_SOURCE 1
static void iov_iter_kvec(struct iov_iter *i,int t,struct kvec *v,int c,size_t n){(void)t;(void)c;i->data=v->iov_base;i->n=n;}
static size_t iov_iter_count(struct iov_iter *i){return i->n;}
static bool copy_from_iter_full(void *p,size_t n,struct iov_iter *i){memcpy(p,i->data,n);i->n-=n;return true;}
static bool is_sync_kiocb(struct kiocb *i){(void)i;return false;}
static struct inode *file_inode(struct file *f){return f->i;}
static unsigned retains, releases;
static struct file *get_file(struct file *f){__atomic_add_fetch(&retains,1,__ATOMIC_SEQ_CST);return f;}
static void fput(struct file *f){(void)f;__atomic_add_fetch(&releases,1,__ATOMIC_SEQ_CST);}
#define INIT_WORK(w,f) ((w)->fn=(f),(w)->next=NULL)
static struct workqueue_struct reads={PTHREAD_MUTEX_INITIALIZER,PTHREAD_COND_INITIALIZER,0,0};
static struct workqueue_struct outer={PTHREAD_MUTEX_INITIALIZER,PTHREAD_COND_INITIALIZER,0,0};
static struct workqueue_struct *system_unbound_wq=&outer;
static bool queue_work(struct workqueue_struct *q,struct work_struct *w){pthread_mutex_lock(&q->mu);if(q->tail)q->tail->next=w;else q->head=w;q->tail=w;pthread_cond_signal(&q->cv);pthread_mutex_unlock(&q->mu);return true;}
static void *run(void *arg){struct workqueue_struct *q=arg;for(;;){pthread_mutex_lock(&q->mu);while(!q->head)pthread_cond_wait(&q->cv,&q->mu);struct work_struct *w=q->head;q->head=w->next;if(!q->head)q->tail=NULL;pthread_mutex_unlock(&q->mu);w->fn(w);}return NULL;}
static pthread_barrier_t started;
static pthread_mutex_t inode_lock=PTHREAD_MUTEX_INITIALIZER,done_mu=PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t done_cv=PTHREAD_COND_INITIALIZER;
static unsigned complete;static bool writeback_done;
static struct work_struct writeback;
static void wb(struct work_struct *w){(void)w;pthread_mutex_lock(&done_mu);writeback_done=true;pthread_cond_broadcast(&done_cv);pthread_mutex_unlock(&done_mu);}
/* Model the actual dependency at ks_write_iter_sync: the first job owns inode
 * lock, queues dirty-folio completion then waits; the other owns a workqueue
 * active slot while waiting inode_lock. The barrier deterministically consumes
 * all two active slots before the dependent writeback is submitted. */
static ssize_t ks_write_iter_sync(struct kiocb *i,struct iov_iter *from){(void)i;pthread_barrier_wait(&started);pthread_mutex_lock(&inode_lock);pthread_mutex_lock(&done_mu);if(!writeback_done){INIT_WORK(&writeback,wb);queue_work(&reads,&writeback);while(!writeback_done)pthread_cond_wait(&done_cv,&done_mu);}pthread_mutex_unlock(&done_mu);pthread_mutex_unlock(&inode_lock);return from->n;}
#include "async_write_actual.h"
static void finish(struct kiocb *i,ssize_t n){(void)i;if(n!=1)abort();pthread_mutex_lock(&done_mu);complete++;pthread_cond_broadcast(&done_cv);pthread_mutex_unlock(&done_mu);}
int main(void){(void)system_unbound_wq;(void)file_inode;pthread_t th;for(unsigned i=0;i<2;i++){pthread_create(&th,NULL,run,&reads);pthread_detach(th);pthread_create(&th,NULL,run,&outer);pthread_detach(th);}pthread_barrier_init(&started,NULL,2);struct ks_fs f={&reads,&outer};struct super_block sb={&f};struct inode inode={&sb};struct file file={&inode};struct kiocb io[2];char data='x';for(unsigned i=0;i<2;i++){io[i]=(struct kiocb){.ki_filp=&file,.ki_complete=finish};struct iov_iter iter={&data,1};if(ks_write_iter(&io[i],&iter)!=-EIOCBQUEUED)abort();}struct timespec until;clock_gettime(CLOCK_REALTIME,&until);until.tv_sec++;pthread_mutex_lock(&done_mu);while(complete<2 || __atomic_load_n(&releases,__ATOMIC_SEQ_CST)<2){int e=pthread_cond_timedwait(&done_cv,&done_mu,&until);if(e==ETIMEDOUT && (complete<2 || __atomic_load_n(&releases,__ATOMIC_SEQ_CST)<2)){fprintf(stderr,"SATURATED_QUEUE_DEPENDENCY no completion; slots occupied by outer writes\n");return 1;}}if(retains!=2 || releases!=2)abort();puts("SATURATED_QUEUE_PASS dependent writeback and both callbacks complete");return 0;}
