/* SPDX-License-Identifier: GPL-3.0-only */
#include <assert.h>
#include <errno.h>
#include <stddef.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
typedef uint64_t u64;
typedef struct { unsigned char bytes[32]; } stqr_object_id;
#define GFP_NOFS 0
#define KS_INVALIDATION_CAPACITY 128
#define I_NEW 1U
#define ARRAY_SIZE(a) (sizeof(a)/sizeof((a)[0]))
#define container_of(p,t,m) ((t *)((char *)(p)-offsetof(t,m)))
struct list_head { struct list_head *next,*prev; };
static unsigned visits,locked,mode,initial=4096,capacity=4097;
static struct list_head *head;
static void *counted_entry(struct list_head *p,size_t offset){if(p!=head)visits++;return (char *)p-offset;}
#define list_entry(p,t,m) ((t *)counted_entry(p,offsetof(t,m)))
#define list_for_each_entry(p,h,m) for(p=list_entry((h)->next,__typeof__(*p),m);&(p)->m!=(h);p=list_entry((p)->m.next,__typeof__(*p),m))
static void add_tail(struct list_head *p,struct list_head *h){p->prev=h->prev;p->next=h;h->prev->next=p;h->prev=p;}
static void del(struct list_head *p){p->prev->next=p->next;p->next->prev=p->prev;p->next=p->prev=NULL;}
struct super_block { void *s_fs_info; };
struct inode { struct super_block *i_sb; unsigned refs,state,hits,i_data; bool freeing,dead,evict; u64 last_generation; };
struct ks_inode { stqr_object_id id;u64 invalidated_generation;struct list_head mount_list;struct inode inode; };
#define KS_I(i) container_of(i,struct ks_inode,inode)
struct work_struct { unsigned unused; };
struct ks_fs { struct work_struct invalidation_work;struct {unsigned count;bool all;stqr_object_id ids[128];} invalidations;u64 invalidation_generation;unsigned inode_lock;struct list_head inodes;void *sb; };
static struct ks_fs fs;
static struct super_block sb={&fs};
static void ks_evict(struct inode *);
static struct ks_inode *nodes;
static void spin_lock(unsigned *l){assert(!locked&&!*l);locked=1;*l=1;}
static void spin_unlock(unsigned *l){assert(locked&&*l);*l=0;locked=0;}
static unsigned inode_state_read_once(struct inode *i){assert(!i->dead);return i->state;}
static struct inode *igrab(struct inode *i){assert(locked&&!i->dead);if(i->freeing)return NULL;i->refs++;return i;}
static void evict(struct inode *i){assert(!i->refs&&!i->dead);ks_evict(i);}
static void list_del_init(struct list_head *p){assert(locked);del(p);p->next=p->prev=p;}
static void truncate_inode_pages_final(void *mapping){(void)mapping;assert(!locked);}
static void clear_inode(struct inode *i){assert(!locked&&!i->refs);i->dead=true;}
static void iput(struct inode *i){assert(!locked&&!i->dead&&i->refs);if(!--i->refs&&i->evict)evict(i);}
static void *kmalloc_array(size_t n,size_t size,unsigned flags){(void)flags;return malloc(n*size);}
#define kfree free
static void cond_resched(void){assert(!locked);}
static unsigned long ks_inode_hash(stqr_object_id id){(void)id;return 0;}
static int inode_match(struct inode *i,void *p){(void)i;(void)p;return 0;}
static struct inode *ilookup5(void *s,unsigned long h,int (*fn)(struct inode*,void*),void *p){(void)s;(void)h;(void)fn;(void)p;abort();}
#define ks_invalidation_clear(q) memset((q),0,sizeof(*(q)))
static void ks_invalidate_one(struct inode *i){
 assert(!locked&&!i->dead&&i->refs);assert(i->last_generation!=fs.invalidation_generation);
 i->last_generation=fs.invalidation_generation;i->hits++;
 if(i==&nodes[0].inode&&i->hits==1&&mode==1){
  /* Reclaim both an unselected node and selected/anchor nodes. Retained
   * anchors cannot be removed; they are evicted when their final ref drops. */
  for(unsigned k=0;k<initial;k++)if(nodes[k].inode.refs>1)nodes[k].inode.evict=true;
  i->evict=true;evict(&nodes[40].inode);
  add_tail(&nodes[initial].mount_list,&fs.inodes);
 }
 if(i==&nodes[0].inode&&i->hits==1&&mode==2)fs.invalidations.all=true;
}
#include "linear_invalidation_actual.h"
int main(int argc,char **argv){
 mode=argc>1?(unsigned)strtoul(argv[1],NULL,10):0;
 nodes=calloc(capacity,sizeof(*nodes));assert(nodes);head=&fs.inodes;
 fs.inodes.next=fs.inodes.prev=&fs.inodes;fs.invalidations.all=true;
 for(unsigned k=0;k<capacity;k++)nodes[k].inode.i_sb=&sb;
 for(unsigned k=0;k<initial;k++)add_tail(&nodes[k].mount_list,&fs.inodes);
 if(mode==1){nodes[15].inode.state=I_NEW;nodes[20].inode.freeing=true;}
 ks_invalidation_worker(&fs.invalidation_work);
 assert(!locked);unsigned selected=0;
 for(unsigned k=0;k<capacity;k++){
  assert(!nodes[k].inode.refs);
  unsigned expected=k<initial?(mode==2?2:1):0;
  if(mode==1&&(k==15||k==20||k==40))expected=0;
  if(mode==1&&k==initial)expected=1;
  assert(nodes[k].inode.hits==expected);selected+=nodes[k].inode.hits;
 }
 unsigned bound=(mode==2?4:2)*capacity+64;
 if(visits>bound){fprintf(stderr,"NONLINEAR_SWEEP visits=%u bound=%u selected=%u\n",visits,bound,selected);return 1;}
 printf("KSTQR_LINEAR_INVALIDATION_PASS mode=%u visits=%u selected=%u generations=%llu refs=0\n",mode,visits,selected,(unsigned long long)fs.invalidation_generation);
 free(nodes);return 0;
}
