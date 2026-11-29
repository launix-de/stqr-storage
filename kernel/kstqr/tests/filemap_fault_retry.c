/* SPDX-License-Identifier: GPL-3.0-only */
#include <assert.h>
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
struct file { struct inode inode; };
struct vm_area_struct { struct file *vm_file; };
struct vm_fault { struct vm_area_struct *vma; unsigned flags; };
#define file_inode(f) (&(f)->inode)
#define KS_I(i) (i)
static int revalidate_result;
static unsigned refreshes, mapped, mmap_releases, vma_releases;
static bool lock_held;
static int ks_revalidate_cache(struct file *file)
{
    assert(file && lock_held);
    refreshes++;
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
    /* The real caller may destroy the VMA immediately after release. */
    vmf->vma = NULL;
}
#include "filemap_fault_actual.h"
int main(void)
{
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
        struct file file = {.inode={.invalidate=stale==1,.revalidate=stale==2}};
        struct vm_area_struct vma = {.vm_file=&file};
        struct vm_fault vmf = {.vma=&vma,.flags=flags[f]|(v ? FAULT_FLAG_VMA_LOCK : 0)};
        refreshes=mapped=mmap_releases=vma_releases=0;lock_held=true;
        revalidate_result=errors[e];
        bool nowait=stale && (flags[f]&FAULT_FLAG_ALLOW_RETRY) && (flags[f]&FAULT_FLAG_RETRY_NOWAIT);
        bool retry=stale && (flags[f]&FAULT_FLAG_ALLOW_RETRY) &&
            (errors[e]==-EINTR || errors[e]==-ERESTARTSYS || errors[e]==-EAGAIN);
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
        cases++;
    }
    printf("FILEMAP_FAULT_RETRY_PASS %u cases\n",cases);
}
