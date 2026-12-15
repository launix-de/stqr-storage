/* SPDX-License-Identifier: GPL-3.0-only */
#define _POSIX_C_SOURCE 200809L
#include <assert.h>
#include <pthread.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#include <stdbool.h>
#include <stdio.h>
#ifndef ERESTARTSYS
#define ERESTARTSYS 512
#endif
typedef unsigned vm_fault_t;
#define FAULT_FLAG_ALLOW_RETRY 4U
#define FAULT_FLAG_RETRY_NOWAIT 8U
#define FAULT_FLAG_KILLABLE 16U
#define FAULT_FLAG_TRIED 32U
#define FAULT_FLAG_VMA_LOCK 4096U
#define VM_FAULT_RETRY 1024U
#define VM_FAULT_SIGBUS 2U
#define VM_FAULT_OOM 1U
#define VM_FAULT_LOCKED 512U
#define READ_ONCE(x) (x)
struct inode { bool invalidate, revalidate; };
struct file { struct inode inode; unsigned refs; };
struct vm_area_struct { struct file *vm_file; };
struct vm_fault { struct vm_area_struct *vma; unsigned flags; };
#define file_inode(f) (&(f)->inode)
#define ks_tune_fault(vmf) ((void)(vmf))
#define KS_I(i) (i)
static int revalidate_result;
static unsigned refreshes, mapped, mmap_releases, vma_releases;
static bool permit_old_lock, lock_held, expect_unlocked, threaded, block_refresh, refresh_entered, release_refresh;
static pthread_rwlock_t mmap_lock = PTHREAD_RWLOCK_INITIALIZER;
static pthread_mutex_t gate = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t changed = PTHREAD_COND_INITIALIZER;
static bool fault_flag_allow_retry_first(unsigned flags)
{
    return (flags & FAULT_FLAG_ALLOW_RETRY) && !(flags & FAULT_FLAG_TRIED);
}
static struct file *get_file(struct file *file)
{
    assert(lock_held && file->refs == 1);
    file->refs++;
    return file;
}
static void fput(struct file *file)
{
    assert(!lock_held && file->refs == 2);
    file->refs--;
}
static int ks_revalidate_cache(struct file *file)
{
    assert(file);
    if (expect_unlocked && lock_held && !permit_old_lock) {
        fputs("METADATA_WITH_FAULT_LOCK\n", stderr);
        abort();
    }
    if (!permit_old_lock) {
        assert(lock_held == !expect_unlocked);
        if (expect_unlocked) assert(file->refs == 2);
    }
    refreshes++;
    if (block_refresh) {
        pthread_mutex_lock(&gate);
        refresh_entered = true;
        pthread_cond_signal(&changed);
        while (!release_refresh) pthread_cond_wait(&changed, &gate);
        pthread_mutex_unlock(&gate);
    }
    if (!revalidate_result) file->inode.invalidate = file->inode.revalidate = false;
    return revalidate_result;
}
static vm_fault_t vmf_error(int err)
{
    assert(err && lock_held);
    return err == -ENOMEM ? VM_FAULT_OOM : VM_FAULT_SIGBUS;
}
static vm_fault_t filemap_fault(struct vm_fault *vmf)
{
    assert(vmf->vma && lock_held);
    mapped++;
    return VM_FAULT_LOCKED;
}
static void release_fault_lock(struct vm_fault *vmf)
{
    assert(vmf->vma && lock_held);
    if (vmf->flags & FAULT_FLAG_VMA_LOCK) vma_releases++;
    else mmap_releases++;
    lock_held = false;
    if (threaded) assert(!pthread_rwlock_unlock(&mmap_lock));
    /* The real caller may destroy the VMA immediately after release. */
    vmf->vma = NULL;
}
#include "filemap_fault_actual.h"
static void *fault_thread(void *arg)
{
    struct vm_fault *vmf = arg;
    assert(!pthread_rwlock_rdlock(&mmap_lock));
    lock_held = true;
    assert(ks_filemap_fault(vmf) == VM_FAULT_RETRY);
    assert(!lock_held && !vmf->vma);
    return NULL;
}
static void writer_progress(void)
{
    struct file file = {.inode={.invalidate=true},.refs=1};
    struct vm_area_struct vma = {.vm_file=&file};
    struct vm_fault vmf = {.vma=&vma,.flags=FAULT_FLAG_ALLOW_RETRY};
    pthread_t thread;
    refreshes=mapped=mmap_releases=vma_releases=0;
    expect_unlocked=threaded=block_refresh=true;
    refresh_entered=release_refresh=false;
    revalidate_result=0;
    assert(!pthread_create(&thread,NULL,fault_thread,&vmf));
    pthread_mutex_lock(&gate);
    while (!refresh_entered) pthread_cond_wait(&changed,&gate);
    /* The actual callback is blocked in metadata I/O, yet a process-wide
     * mapping writer must progress. No timing-dependent sleep is needed. */
    if (pthread_rwlock_trywrlock(&mmap_lock)) {
        fputs("MMAP_WRITER_BLOCKED_BY_METADATA\n",stderr);
        abort();
    }
    assert(!pthread_rwlock_unlock(&mmap_lock));
    release_refresh=true;
    pthread_cond_signal(&changed);
    pthread_mutex_unlock(&gate);
    assert(!pthread_join(thread,NULL));
    assert(file.refs==1 && refreshes==1 && !mapped && !lock_held);
    threaded=block_refresh=expect_unlocked=false;
    vmf.vma=&vma; vmf.flags|=FAULT_FLAG_TRIED;
    lock_held=true;
    assert(ks_filemap_fault(&vmf)==VM_FAULT_LOCKED);
    assert(refreshes==1 && mapped==1 && lock_held);
    puts("FILEMAP_WRITER_PROGRESS_PASS");
}
int main(int argc, char **argv)
{
    if (argc == 2 && !strcmp(argv[1], "writer-negative")) {
        permit_old_lock=true;
        writer_progress();
        return 0;
    }
    const unsigned flags[] = {0, FAULT_FLAG_KILLABLE,
        FAULT_FLAG_ALLOW_RETRY, FAULT_FLAG_ALLOW_RETRY|FAULT_FLAG_KILLABLE,
        FAULT_FLAG_ALLOW_RETRY|FAULT_FLAG_TRIED,
        FAULT_FLAG_ALLOW_RETRY|FAULT_FLAG_RETRY_NOWAIT,
        FAULT_FLAG_ALLOW_RETRY|FAULT_FLAG_RETRY_NOWAIT|FAULT_FLAG_TRIED};
    const int errors[] = {0, -EINTR, -ERESTARTSYS, -EAGAIN, -ENOMEM, -EIO, -EUCLEAN, -ENOENT};
    unsigned cases=0;
    for (unsigned f=0; f<sizeof(flags)/sizeof(flags[0]); f++)
    for (unsigned v=0; v<2; v++)
    for (unsigned stale=0; stale<3; stale++)
    for (unsigned e=0; e<sizeof(errors)/sizeof(errors[0]); e++) {
        struct file file = {.inode={.invalidate=stale==1,.revalidate=stale==2},.refs=1};
        struct vm_area_struct vma = {.vm_file=&file};
        struct vm_fault vmf = {.vma=&vma,.flags=flags[f]|(v ? FAULT_FLAG_VMA_LOCK : 0)};
        refreshes=mapped=mmap_releases=vma_releases=0;lock_held=true;
        revalidate_result=errors[e];
        bool nowait=stale && (flags[f]&FAULT_FLAG_ALLOW_RETRY) && (flags[f]&FAULT_FLAG_RETRY_NOWAIT);
        expect_unlocked=stale && !nowait && fault_flag_allow_retry_first(flags[f]);
        bool retry=expect_unlocked || (stale && (flags[f]&FAULT_FLAG_ALLOW_RETRY) &&
            (errors[e]==-EINTR || errors[e]==-ERESTARTSYS || errors[e]==-EAGAIN));
        vm_fault_t got=ks_filemap_fault(&vmf);
        if (nowait) {
            assert(got==VM_FAULT_RETRY && lock_held);
            assert(!refreshes && !mapped && !mmap_releases && !vma_releases);
        } else if (retry) {
            assert(got==VM_FAULT_RETRY && !lock_held);
            assert(refreshes==1 && !mapped);
            assert(mmap_releases==!v && vma_releases==v);
        } else if (stale && errors[e]) {
            assert(got==(errors[e]==-ENOMEM ? VM_FAULT_OOM : VM_FAULT_SIGBUS));
            assert(lock_held && refreshes==1 && !mapped);
            assert(!mmap_releases && !vma_releases);
        } else {
            assert(got==VM_FAULT_LOCKED && lock_held && mapped==1);
            assert(refreshes==(stale!=0));
            assert(!mmap_releases && !vma_releases);
        }
        assert(file.refs==1);
        cases++;
    }
    writer_progress();
    printf("FILEMAP_FAULT_RETRY_PASS %u cases\n",cases);
}
