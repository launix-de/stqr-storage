/* SPDX-License-Identifier: GPL-3.0-only */
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>
#include "subscription_wait.h"
#define CHECK(x) do { if (!(x)) { fprintf(stderr,"writeback line %d: %s (%s)\n",__LINE__,#x,strerror(errno)); exit(1); } } while(0)
static double now(void) { struct timespec ts; CHECK(!clock_gettime(CLOCK_MONOTONIC,&ts)); return ts.tv_sec+ts.tv_nsec/1e9; }
static const char *endpoint;
struct counters { unsigned long long cas, batches, folios, snapshot, prepare, publish, retries, backend_syncs, backend_bytes; };
static unsigned long long field(const char *text,const char *key) { const char *p=strstr(text,key); return p?strtoull(p+strlen(key),NULL,10):0; }
static struct counters counters(void) {
    char *line=NULL; size_t cap=0; struct counters c={0}; int found=0;
    FILE *f=fopen("/proc/self/mountstats","r"); CHECK(f);
    while(getline(&line,&cap,f)>0) {
        if(strstr(line," mounted on /mnt ")) found=1;
        else if(strstr(line,"device ")) found=0;
        if(found && strstr(line,"stqr:")) {
            c.cas=field(line,"rpc_cas="); c.batches=field(line,"writeback_batches="); c.folios=field(line,"writeback_folios=");
            c.snapshot=field(line,"write_snapshot_ns="); c.prepare=field(line,"write_prepare_ns="); c.publish=field(line,"write_publish_ns="); c.retries=field(line,"write_retries="); break;
        }
    }
    free(line); CHECK(!fclose(f));
    if(endpoint) {
        char address[512],json[4096]; int status;
        snprintf(address,sizeof(address),"%s/__kstqr_test/io-stats",endpoint);
        pid_t child=fork();CHECK(child>=0);
        if(!child){execl("/bin/busybox","wget","-q","-O","/run/stqr-bench-io.json",address,NULL);_exit(127);}
        CHECK(waitpid(child,&status,0)==child&&WIFEXITED(status)&&!WEXITSTATUS(status));
        f=fopen("/run/stqr-bench-io.json","r");CHECK(f);size_t n=fread(json,1,sizeof(json)-1,f);json[n]=0;CHECK(!fclose(f));
        CHECK(strstr(json,"\"sync_ops\":"));
        c.backend_syncs=field(json,"\"sync_ops\":");c.backend_bytes=field(json,"\"write_bytes\":");
    }
    return c;
}
static unsigned long long report(const char *test,int rep,double start,double units,const char *unit,struct counters a) {
    double elapsed=now()-start; struct counters b=counters();
    printf("KSTQR_WRITE_BENCH {\"test\":\"%s\",\"rep\":%d,\"seconds\":%.9f,\"rate\":%.3f,\"unit\":\"%s\",\"cas\":%llu,\"batches\":%llu,\"folios\":%llu,\"snapshot_ns\":%llu,\"prepare_ns\":%llu,\"publish_ns\":%llu,\"retries\":%llu,\"backend_syncs\":%llu,\"backend_bytes\":%llu}\n",test,rep,elapsed,units/elapsed,unit,b.cas-a.cas,b.batches-a.batches,b.folios-a.folios,b.snapshot-a.snapshot,b.prepare-a.prepare,b.publish-a.publish,b.retries-a.retries,b.backend_syncs-a.backend_syncs,b.backend_bytes-a.backend_bytes);
    return b.backend_syncs-a.backend_syncs;
}
static int newfile(const char *name,int rep,size_t size) {
    char path[128]; snprintf(path,sizeof(path),"/mnt/wb-%s-%d",name,rep);
    int fd=open(path,O_CREAT|O_TRUNC|O_RDWR,0600); CHECK(fd>=0); CHECK(!ftruncate(fd,size)); return fd;
}
static void verify(int fd,const char *expected,size_t size) {
    char *copy=malloc(size); CHECK(copy); CHECK(pread(fd,copy,size,0)==(ssize_t)size); CHECK(!memcmp(copy,expected,size)); free(copy);
}
/* Each pass uses a fresh directory. Include serial close and a burst of
 * independently open files, with identical data and fsync placement. */
static void small_files(int rep, int width, int durable, size_t size) {
    char dir[96],path[128],data[4096];
    int fd[16];
    char test[48];
    snprintf(test,sizeof(test),"%s_%s_%zu",width==1?"serial":"burst",durable?"fsync":"close",size);
    snprintf(dir,sizeof(dir),"/mnt/%s-%d",test,rep);
    CHECK(!mkdir(dir,0700));
    struct counters c=counters();
    double start=now();
    for(int base=0;base<48;base+=width) {
        for(int i=0;i<width;i++) {
            snprintf(path,sizeof(path),"%s/%d",dir,base+i);
            fd[i]=open(path,O_CREAT|O_EXCL|O_WRONLY,0600); CHECK(fd[i]>=0);
            memset(data,base+i+1,size);
            CHECK(write(fd[i],data,size)==(ssize_t)size);
        }
        for(int i=0;i<width;i++) {
            if(durable) CHECK(!fsync(fd[i]));
            CHECK(!close(fd[i]));
        }
    }
    unsigned long long syncs=report(test,rep,start,48,"files/s",c);
    /* The isolated benchmark server has no other writers. Ordinary close
     * publishes bytes but must never request a persistence barrier. */
    if(endpoint) CHECK(durable ? syncs>0 : syncs==0);
    for(int i=0;i<48;i++) {
        snprintf(path,sizeof(path),"%s/%d",dir,i);
        int check=open(path,O_RDONLY); CHECK(check>=0);
        memset(data,i+1,size);
        verify(check,data,size); CHECK(!close(check));
    }
}
static void benchmark(void) {
    const size_t length=1U<<20; char *source=malloc(length); CHECK(source); memset(source,'D',length);
    for(int rep=0;rep<3;rep++) {
        for(size_t size=512;size<=4096;size*=8) {
            small_files(rep,1,0,size);
            small_files(rep,1,1,size);
            small_files(rep,16,0,size);
            small_files(rep,16,1,size);
        }
        /* Normal create/write/read/close/reopen is a visibility workload. Keep
         * its physical Sync delta separate from the subsequent explicit fsync. */
        struct counters c=counters();double start=now();
        int fd=newfile("unsynced",rep,0);
        for(unsigned n=0;n<32;n++) {
            memset(source+n*4096,'a'+n%26,4096);
            CHECK(write(fd,source+n*4096,4096)==4096);
        }
        verify(fd,source,32*4096);CHECK(!close(fd));
        char unsynced[128];snprintf(unsynced,sizeof(unsynced),"/mnt/wb-unsynced-%d",rep);
        fd=open(unsynced,O_RDWR);CHECK(fd>=0);verify(fd,source,32*4096);
        report("small_write_no_fsync",rep,start,32.0*4096/(1U<<20),"MiB/s",c);
        c=counters();start=now();CHECK(!fsync(fd));
        report("small_write_explicit_fsync",rep,start,1,"fences/s",c);CHECK(!close(fd));
        memset(source,'D',length);
        fd=newfile("direct",rep,0); c=counters(); start=now();
        for(int n=0;n<8;n++)CHECK(write(fd,source,length)==(ssize_t)length);
        CHECK(!fsync(fd)); report("direct_write_fsync",rep,start,8,"MiB/s",c); CHECK(!close(fd));
        fd=newfile("dense",rep,length); char *p=mmap(NULL,length,PROT_READ|PROT_WRITE,MAP_SHARED,fd,0); CHECK(p!=MAP_FAILED);
        c=counters(); start=now(); memset(p,'M',length); CHECK(!msync(p,length,MS_SYNC)); CHECK(!fsync(fd));
        report("mmap_dense_msync",rep,start,1,"MiB/s",c);
        memset(source,'M',length); verify(fd,source,length); CHECK(!munmap(p,length)); CHECK(!close(fd)); memset(source,'D',length);
        fd=newfile("sparse",rep,length); p=mmap(NULL,length,PROT_READ|PROT_WRITE,MAP_SHARED,fd,0); CHECK(p!=MAP_FAILED);
        c=counters(); start=now(); for(int n=0;n<32;n++)memset(p+n*32768,'H',4096);
        CHECK(!msync(p,length,MS_SYNC)); CHECK(!fsync(fd)); report("mmap_sparse_msync",rep,start,32.0*4096/(1U<<20),"MiB/s",c);
        memset(source,0,length); for(int n=0;n<32;n++)memset(source+n*32768,'H',4096); verify(fd,source,length);
        CHECK(!munmap(p,length)); CHECK(!close(fd)); memset(source,'D',length);
        fd=newfile("commit4k",rep,4096); p=mmap(NULL,4096,PROT_READ|PROT_WRITE,MAP_SHARED,fd,0); CHECK(p!=MAP_FAILED);
        c=counters(); start=now(); for(int n=0;n<32;n++){memset(p,'a'+n%26,4096);CHECK(!msync(p,4096,MS_SYNC));}
        CHECK(!fsync(fd)); report("mmap_4k_commit",rep,start,32,"commits/s",c); CHECK(!munmap(p,4096)); CHECK(!close(fd));
    }
    free(source);
}
/* Race refaults in a retained page against truncate and buffered writes.
 * Synchronize checks of the discarded suffix with the writer. */
static void truncate_mappings(void)
{
    size_t page = sysconf(_SC_PAGESIZE), length = 3 * page;
    int fd = newfile("truncate", 0, length);
    char *a = mmap(NULL, length, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    char *b = mmap(NULL, length, PROT_READ, MAP_SHARED, fd, 0);
    CHECK(a != MAP_FAILED && b != MAP_FAILED);
    a[0] = 'K';
    CHECK(!msync(a, page, MS_SYNC));
    int ready[2], status;
    CHECK(!pipe(ready));
    pid_t reader = fork();
    CHECK(reader >= 0);
    if (!reader) {
        close(ready[0]);
        CHECK(fcntl(ready[1], F_SETFL, O_NONBLOCK) == 0);
        for (;;) {
            CHECK(!madvise(b, page, MADV_DONTNEED));
            CHECK(*(volatile char *)b == 'K');
            if (write(ready[1], "!", 1) < 0)
                CHECK(errno == EAGAIN);
            usleep(100);
        }
    }
    close(ready[1]);
    char signal_byte;
    CHECK(read(ready[0], &signal_byte, 1) == 1);
    for (unsigned round = 0; round < 16; round++) {
        char value = 'A' + round;
        memset(a + page, value, page * 2);
        CHECK(pwrite(fd, &value, 1, page - 1) == 1);
        CHECK(b[page - 1] == value);
        CHECK(!ftruncate(fd, page + 17));
        if (!round) {
            pid_t probe = fork();
            CHECK(probe >= 0);
            if (!probe) {
                (void)*(volatile char *)(b + 2 * page);
                _exit(1);
            }
            CHECK(waitpid(probe, &status, 0) == probe);
            CHECK(WIFSIGNALED(status) && WTERMSIG(status) == SIGBUS);
        }
        CHECK(!ftruncate(fd, length));
        CHECK(!madvise(b, length, MADV_DONTNEED));
        CHECK(b[0] == 'K' && b[page - 1] == value && b[page + 16] == value);
        for (size_t j = page + 17; j < length; j++)
            CHECK(!b[j] && !a[j]);
    }
    CHECK(!fsync(fd));
    CHECK(!kill(reader, SIGTERM));
    CHECK(waitpid(reader, &status, 0) == reader);
    CHECK(WIFSIGNALED(status) && WTERMSIG(status) == SIGTERM);
    close(ready[0]);
    CHECK(!munmap(a, length) && !munmap(b, length) && !close(fd));
    puts("KSTQR_TRUNCATE_MAPPINGS_PASS");
}

static void correctness(void) {
    truncate_mappings();
    /* Gaps, clipped msync ranges, partial EOF and a batch crossing 1 MiB. */
    size_t length=(2U<<20)+37; char *expected=malloc(length); CHECK(expected); memset(expected,'B',length);
    int fd=newfile("edges",0,length); CHECK(pwrite(fd,expected,length,0)==(ssize_t)length);
    /* Establish the remote baseline before testing clipped mmap writeback;
     * ordinary writes now remain dirty locally until publication. */
    CHECK(!fsync(fd));
    char *p=mmap(NULL,length,PROT_READ|PROT_WRITE,MAP_SHARED,fd,0); CHECK(p!=MAP_FAILED);
    memset(p,'A',4096); memset(expected,'A',4096);
    memset(p+8192,'C',4096); memset(expected+8192,'C',4096);
    memset(p+(1U<<20)-4096,'X',12288); memset(expected+(1U<<20)-4096,'X',12288);
    memset(p+(2U<<20),'Z',37); memset(expected+(2U<<20),'Z',37);
    CHECK(!msync(p,12288,MS_SYNC));
    /* A second mount observes exactly the completed range. Unsubmitted gaps
     * and still-dirty distant pages must not be accidentally included. */
    int other=test_open_eventually("/other/wb-edges-0",O_RDONLY); CHECK(other>=0); char data[4096];
    CHECK(pread(other,data,4096,4096)==4096); for(int j=0;j<4096;j++)CHECK(data[j]=='B');
    CHECK(pread(other,data,4096,(1U<<20)-4096)==4096); for(int j=0;j<4096;j++)CHECK(data[j]=='B');
    CHECK(!msync(p,length,MS_SYNC)); CHECK(!fsync(fd));
    verify(fd,expected,length);
    char *observed=malloc(length);CHECK(observed);
    CHECK(test_pread_eventually(other,observed,length,0,expected)==(ssize_t)length);free(observed);
    CHECK(!munmap(p,length)); CHECK(!close(fd)); CHECK(!close(other)); free(expected);
    puts("KSTQR_WRITEBACK_EDGES_PASS");
}
int main(int argc,char **argv) {
    setvbuf(stdout,NULL,_IOLBF,0);
    if(argc>2)endpoint=argv[2];
    if(argc>1 && !strcmp(argv[1],"benchmark"))benchmark(); else correctness();
    return 0;
}
