/* SPDX-License-Identifier: GPL-3.0-only */
#define _GNU_SOURCE
#include <errno.h>
#include <dirent.h>
#include <time.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>
#define CHECK(x) do { if (!(x)) { fprintf(stderr,"KSTQR_DIRECTORY_CACHE_CHECK_%d\n",__LINE__); fprintf(stderr,"directory cache line %d: %s (%s)\n",__LINE__,#x,strerror(errno)); exit(1); } } while(0)
#define FILES 160
struct counters { unsigned long long get, range; };
static struct counters counters(const char *mount) {
    FILE *f=fopen("/proc/self/mountstats","r"); CHECK(f);
    char *line=NULL, needle[128]; size_t cap=0; int selected=0, found=0;
    struct counters result={0};
    CHECK(snprintf(needle,sizeof(needle),"mounted on %s with fstype kstqr",mount)>0);
    while(getline(&line,&cap,f)>0) {
        if(!strncmp(line,"device ",7)) selected=strstr(line,needle)!=NULL;
        if(selected && strstr(line,"rpc_get=")) {
            result.get=strtoull(strstr(line,"rpc_get=")+8,NULL,10);
            CHECK(strstr(line,"rpc_range="));
            result.range=strtoull(strstr(line,"rpc_range=")+10,NULL,10);
            found=1; break;
        }
    }
    free(line); CHECK(!ferror(f)); CHECK(!fclose(f)); CHECK(found); return result;
}
static void path(char *out,size_t size,const char *mount,unsigned i) {
    int n=snprintf(out,size,"%s/directory-cache/item%04u",mount,i);
    CHECK(n>0 && (size_t)n<size);
}
static void exists(const char *mount,unsigned i) {
    char name[160]; struct stat st; path(name,sizeof(name),mount,i);
    CHECK(!stat(name,&st)); CHECK(S_ISREG(st.st_mode));
}
static double seconds(void) {
    struct timespec ts;
    CHECK(!clock_gettime(CLOCK_MONOTONIC,&ts));
    return ts.tv_sec+ts.tv_nsec*1e-9;
}
static void listing(unsigned count, size_t buffer) {
    char data[32768] __attribute__((aligned(8)));
    int fd=open("/readonly/directory-cache",O_RDONLY|O_DIRECTORY);
    CHECK(fd>=0);
    unsigned seen=0;
    double start=seconds();
    for (;;) {
        ssize_t size=getdents64(fd,data,buffer);
        CHECK(size>=0);
        if (!size) break;
        for (size_t pos=0;pos<(size_t)size;) {
            struct dirent64 *d=(void *)(data+pos);
            CHECK(d->d_reclen && pos+d->d_reclen<=(size_t)size);
            pos+=d->d_reclen;
            if (!strcmp(d->d_name,".") || !strcmp(d->d_name,"..")) continue;
            char expected[32];
            snprintf(expected,sizeof(expected),"item%04u",seen++);
            CHECK(d->d_type==DT_REG && !strcmp(d->d_name,expected));
        }
    }
    CHECK(seen==count);
    printf("KSTQR_DIRECTORY_CACHE listing entries=%u buffer=%zu ms=%.2f\n",seen,buffer,(seconds()-start)*1000);
    CHECK(!close(fd));
}
int main(int argc,char **argv) {
    CHECK(argc==2);
    if(!strcmp(argv[1],"list")) {
        listing(1000,32768);
        listing(1000,32768);
        return 0;
    }
    if(!strcmp(argv[1],"setup") || !strcmp(argv[1],"populate")) {
        unsigned count=!strcmp(argv[1],"populate")?1000:FILES;
        CHECK(!mkdir("/mnt/directory-cache",0755));
        for(unsigned i=0;i<count;i++) {
            char name[160]; path(name,sizeof(name),"/mnt",i);
            int fd=open(name,O_CREAT|O_EXCL|O_WRONLY,0600); CHECK(fd>=0); CHECK(!close(fd));
        }
        puts("directory-cache: populated non-inline STDR directory"); return 0;
    }
    CHECK(!strcmp(argv[1],"check"));
    exists("/readonly",0); /* Populate and validate one exact directory head. */
    struct counters before=counters("/readonly");
    for(unsigned i=1;i<FILES;i++) exists("/readonly",i);
    struct counters after=counters("/readonly");
    printf("KSTQR_DIRECTORY_CACHE names=%u get=%llu range=%llu\n",FILES-1,after.get-before.get,after.range-before.range);
    /* Every cold name still validates the mutable inode at its owner. Cached
     * names remove body/index reads, never the concurrent-writer guard. */
    CHECK(after.get-before.get>=FILES/2);
    CHECK(after.range-before.range<=4);

    /* Read only the dots through a fresh mount. No more than one window
     * of child metadata may be fetched before an early close. */
    int probe=open("/tiny/directory-cache",O_RDONLY|O_DIRECTORY);
    CHECK(probe>=0);
    char dots[64];
    before=counters("/tiny");
    CHECK(getdents64(probe,dots,sizeof(dots))==48);
    CHECK(!close(probe));
    after=counters("/tiny");
    CHECK(after.get-before.get<=10);
    listing(FILES,32768);
    listing(FILES,64);
    /* Same-size rename must invalidate by exact head, not inode/size alone. */
    CHECK(!rename("/mnt/directory-cache/item0000","/mnt/directory-cache/new_0000"));
    struct stat st; errno=0;
    CHECK(stat("/readonly/directory-cache/item0000",&st)<0 && errno==ENOENT);
    CHECK(!stat("/readonly/directory-cache/new_0000",&st));
    int fd=open("/mnt/directory-cache/added",O_CREAT|O_EXCL|O_WRONLY,0600);
    CHECK(fd>=0); CHECK(!close(fd));
    CHECK(!stat("/readonly/directory-cache/added",&st));
    exists("/readonly",FILES-1);

    /* A 4-KiB metadata budget cannot admit this decoded body. Fallback is a
     * real positive control: lookups stay correct and perform payload reads. */
    exists("/tiny",1); before=counters("/tiny");
    for(unsigned i=2;i<18;i++) exists("/tiny",i);
    after=counters("/tiny");
    printf("KSTQR_DIRECTORY_CACHE tiny_get=%llu tiny_range=%llu\n",after.get-before.get,after.range-before.range);
    CHECK(after.range>before.range);
    CHECK(!stat("/tiny/directory-cache/new_0000",&st));
    errno=0; CHECK(stat("/tiny/directory-cache/item0000",&st)<0 && errno==ENOENT);
    puts("KSTQR_DIRECTORY_CACHE_PASS"); return 0;
}
