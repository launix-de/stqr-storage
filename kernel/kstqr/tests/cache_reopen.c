/* SPDX-License-Identifier: GPL-3.0-only */
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/stat.h>
#define CHECK(x) do { if (!(x)) { fprintf(stderr,"cache reopen line %d: %s (%s)\n",__LINE__,#x,strerror(errno)); exit(1); } } while(0)
static const char *mountpoint="mounted on /readonly with fstype kstqr";
static unsigned long long counter(const char *key) {
    FILE *f=fopen("/proc/self/mountstats","r"); CHECK(f);
    char *line=NULL; size_t capacity=0; int selected=0;
    unsigned long long result=0; int found=0;
    while(getline(&line,&capacity,f)>0) {
        if(!strncmp(line,"device ",7)) selected=strstr(line,mountpoint)!=NULL;
        char *p=selected?strstr(line,key):NULL;
        if(p) { result=strtoull(p+strlen(key),NULL,10); found=1; break; }
    }
    free(line); CHECK(!ferror(f)); CHECK(!fclose(f)); CHECK(found); return result;
}
static void read_file(void) {
    unsigned char data[65536]; size_t at=0; ssize_t got;
    int fd=open("/readonly/cache-reopen",O_RDONLY); CHECK(fd>=0);
    while((got=read(fd,data,sizeof(data)))>0) {
        for(ssize_t i=0;i<got;i++) { CHECK(data[i]=='R'); }
        at+=(size_t)got;
    }
    CHECK(!got && at==(1U<<20)); CHECK(!close(fd));
}
static void test_writes(void) {
    mountpoint="mounted on /mnt with fstype kstqr";
    static unsigned char page[4096], data[1<<20];
    memset(data,'A',sizeof(data));
    const char *name="/mnt/local-io";
    int fd=open(name,O_CREAT|O_EXCL|O_RDWR,0600); CHECK(fd>=0);
    CHECK(write(fd,data,sizeof(data))==sizeof(data) && !fsync(fd));
    CHECK(!posix_fadvise(fd,0,0,POSIX_FADV_DONTNEED));
    memset(page,'B',sizeof(page));
    unsigned long long ranges=counter("rpc_range=");
    CHECK(pwrite(fd,page,sizeof(page),0)==sizeof(page));
    CHECK(counter("rpc_range=")==ranges);
    CHECK(pwrite(fd,"C",1,8193)==1 && !fsync(fd) && !close(fd));
    fd=open(name,O_RDWR|O_APPEND); CHECK(fd>=0);
    CHECK(pread(fd,data,sizeof(data),0)==sizeof(data));
    CHECK(!memcmp(data,page,sizeof(page)) && data[8192]=='A' && data[8193]=='C' && data[8194]=='A');
    unsigned long long reads=counter("read_bytes=");
    CHECK(write(fd,"tail",4)==4);
    CHECK(pread(fd,page,sizeof(page),0)==sizeof(page) && page[0]=='B');
    CHECK(counter("read_bytes=")==reads);
    CHECK(pread(fd,page,4,sizeof(data))==4 && !memcmp(page,"tail",4));
    CHECK(!close(fd));
    puts("KSTQR_LOCAL_IO_PASS");
}
int main(int argc, char **argv) {
    if (argc==2 && !strcmp(argv[1],"writes")) { test_writes(); return 0; }
    read_file();
    int fd=open("/readonly/cache-reopen",O_RDONLY); CHECK(fd>=0);
    struct stat st;
    char byte;
    CHECK(!fstat(fd,&st) && pread(fd,&byte,1,0)==1);
    /* A clean, subscribed inode needs neither raw snapshot copies nor RPCs.
     * Warm reopens below must keep the same coverage. */
    unsigned long long hits=counter("cache_hits="), misses=counter("cache_misses=");
    unsigned long long gets=counter("rpc_get=");
    for(unsigned i=0;i<64;i++) {
        CHECK(!stat("/readonly/cache-reopen",&st) && st.st_size==(1U<<20));
        CHECK(pread(fd,&byte,1,i*4096)==1 && byte=='R');
    }
    CHECK(counter("cache_hits=")==hits && counter("cache_misses=")==misses);
    CHECK(counter("rpc_get=")==gets);
    CHECK(!close(fd));
    unsigned long long before=counter("read_bytes=");
    for(unsigned i=0;i<8;i++)read_file();
    CHECK(counter("rpc_get=")==gets);
    unsigned long long delta=counter("read_bytes=")-before;
    printf("KSTQR_CACHE_REOPEN bytes=%llu opens=8\n",delta);
    /* The warm file has uninterrupted metadata subscription coverage and no
     * writers. Allow a conservative extra window, not one full reload/open. */
    CHECK(delta<=(1U<<20)); puts("KSTQR_CACHE_REOPEN_PASS"); return 0;
}
