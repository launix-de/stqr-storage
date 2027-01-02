/* SPDX-License-Identifier: GPL-3.0-only */
#define _GNU_SOURCE
#include <errno.h>
#include <arpa/inet.h>
#include <sys/socket.h>
#include <fcntl.h>
#include <linux/aio_abi.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/uio.h>
#include <sys/wait.h>
#include <unistd.h>
#include "subscription_wait.h"
#define CHECK(x) do { if (!(x)) { fprintf(stderr,"buffered line %d: %s (%s)\n",__LINE__,#x,strerror(errno)); exit(1); } } while(0)
/* Perform control HTTP in this process. A fork/exec wget helper would close
 * inherited file descriptors, correctly triggering close publication before
 * the intended remote dirty-page race can be exercised. */
static void control(const char *endpoint, const char *action)
{
    char host[64],request[1024],reply[1024];unsigned port;size_t got=0;
    CHECK(sscanf(endpoint,"http://%63[^:]:%u",host,&port)==2 && port<=65535);
    struct sockaddr_in address={.sin_family=AF_INET,.sin_port=htons(port)};
    CHECK(inet_pton(AF_INET,host,&address.sin_addr)==1);
    int fd=socket(AF_INET,SOCK_STREAM|SOCK_CLOEXEC,0); CHECK(fd>=0);
    CHECK(!connect(fd,(struct sockaddr *)&address,sizeof(address)));
    int length=snprintf(request,sizeof(request),
        "GET /__kstqr_test/%s HTTP/1.1\r\nHost: %s:%u\r\nConnection: close\r\n\r\n",action,host,port);
    CHECK(length>0 && length<(int)sizeof(request));
    for(size_t sent=0;sent<(size_t)length;) {
        ssize_t n=send(fd,request+sent,length-sent,MSG_NOSIGNAL);
        if(n<0 && errno==EINTR)continue;
        CHECK(n>0);sent+=n;
    }
    for(;;) {
        char bytes[512];ssize_t n=recv(fd,bytes,sizeof(bytes),0);
        if(n<0 && errno==EINTR)continue;
        CHECK(n>=0);if(!n)break;
        size_t copy=(size_t)n<sizeof(reply)-1-got?(size_t)n:sizeof(reply)-1-got;
        memcpy(reply+got,bytes,copy);got+=copy;
    }
    reply[got]=0;CHECK(!close(fd));int status=0;
    CHECK(sscanf(reply,"HTTP/%*s %d",&status)==1 && status==200);
}
static void contents(int fd, const char *expected, size_t length)
{
    char *actual=malloc(length); CHECK(actual);
    CHECK(pread(fd,actual,length,0)==(ssize_t)length);
    CHECK(!memcmp(actual,expected,length)); free(actual);
}
static void dirty_coherence(const char *endpoint)
{
    const size_t length=3*4096+37;
    char *expected=calloc(1,length+6); CHECK(expected);
    memset(expected,'A',8192);
    int fd=open("/mnt/buffered-coherence",O_CREAT|O_TRUNC|O_RDWR|O_CLOEXEC,0600); CHECK(fd>=0);
    CHECK(write(fd,expected,8192)==8192); CHECK(!fsync(fd));
    /* A remote metadata notification/open lookup cannot erase a locally
     * extended dirty EOF or its bytes using the still-short remote head. */
    CHECK(pwrite(fd,"LOC!",4,length-4)==4); memcpy(expected+length-4,"LOC!",4);
    control(endpoint,"buffered-coherence/attributes");
    struct stat st;
    CHECK(!fstat(fd,&st) && st.st_size==(off_t)length);
    int local=open("/mnt/buffered-coherence",O_RDONLY|O_CLOEXEC); CHECK(local>=0);
    contents(local,expected,length); CHECK(!close(local));
    CHECK(!fsync(fd));
    /* Appending on another client must survive publishing an older mount's
     * dirty prefix. ks_write merges current remote size rather than truncating
     * to the writeback mapping's cached EOF. */
    CHECK(pwrite(fd,"P",1,0)==1); expected[0]='P';
    control(endpoint,"buffered-coherence/append");
    CHECK(!fstat(fd,&st) && st.st_size>=(off_t)length);
    CHECK(!fsync(fd)); memcpy(expected+length,"REMOTE",6);
    contents(fd,expected,length+6);
    /* Remote truncate does not discard local dirty pages. A subsequent local
     * publication can regrow to that dirty page's end; unmodified remote pages
     * remain truncated, and reads refresh them after writeback. */
    CHECK(pwrite(fd,"DIRTY",5,4096+7)==5);
    control(endpoint,"buffered-coherence/truncate");
    char bytes[5]; CHECK(pread(fd,bytes,5,4096+7)==5 && !memcmp(bytes,"DIRTY",5));
    CHECK(!fstat(fd,&st) && st.st_size>=(off_t)length);
    CHECK(!fsync(fd));
    CHECK(!fstat(fd,&st) && st.st_size==8192);
    memset(expected,0,4096); memset(expected+4096,'A',4096); memcpy(expected+4096+7,"DIRTY",5);
    contents(fd,expected,8192); CHECK(!close(fd)); free(expected);
    puts("KSTQR_BUFFERED_DIRTY_COHERENCE_PASS");
}
/* Ordinary close must not force publication. Explicit sync reports a delayed
 * publication failure while dirty bytes remain available for retry. */
static void close_publication(const char *endpoint)
{
    int fd=open("/mnt/buffered-close",O_CREAT|O_TRUNC|O_RDWR|O_CLOEXEC,0600); CHECK(fd>=0);
    int duplicate=fcntl(fd,F_DUPFD_CLOEXEC,0); CHECK(duplicate>=0);
    control(endpoint,"writeback-fail");
    CHECK(write(fd,"close-data",10)==10);
    int closed=close(duplicate); CHECK(!closed || errno==EREMOTEIO);
    CHECK(fsync(fd)<0 && errno==EREMOTEIO);
    contents(fd,"close-data",10);
    control(endpoint,"writeback-retry");
    int err=-1;
    for(unsigned attempt=0;attempt<3;attempt++) {
        err=fsync(fd); if(!err)break; CHECK(errno==EREMOTEIO);
    }
    CHECK(!err); CHECK(!close(fd));
    int other=test_open_eventually("/other/buffered-close",O_RDONLY|O_CLOEXEC); CHECK(other>=0);
    char bytes[10]; CHECK(test_pread_eventually(other,bytes,sizeof(bytes),0,"close-data")==10);
    CHECK(!close(other));
    puts("KSTQR_BUFFERED_CLOSE_PASS async_close_sync_error_retry_retained_bytes");
}
static unsigned long long batches(void)
{
    FILE *f=fopen("/proc/self/mountstats","r"); CHECK(f);
    char *line=NULL; size_t cap=0; int selected=0,found=0;
    unsigned long long value=0;
    while(getline(&line,&cap,f)>0) {
        if(!strncmp(line,"device ",7)) selected=strstr(line,"mounted on /mnt with fstype kstqr")!=NULL;
        char *p=selected?strstr(line,"writeback_batches="):NULL;
        if(p) { value=strtoull(p+strlen("writeback_batches="),NULL,10); found=1; break; }
    }
    free(line); CHECK(!ferror(f)); CHECK(!fclose(f)); CHECK(found); return value;
}
static void first_page_publication(const char *endpoint)
{
    size_t size = (size_t)sysconf(_SC_PAGESIZE);
    char *data = malloc(size); CHECK(data);
    memset(data, 'P', size);
    int fd = open("/mnt/first-page",O_CREAT|O_EXCL|O_RDWR,0600); CHECK(fd>=0);
    int other = dup(fd); CHECK(other>=0);
    int sibling=open("/mnt/second-page",O_CREAT|O_EXCL|O_RDWR,0600); CHECK(sibling>=0);
    int extra=dup(sibling); CHECK(extra>=0);
    unsigned long long before=batches();
    control(endpoint,"writeback-fail");
    CHECK(write(fd,data,size)==(ssize_t)size);
    CHECK(write(sibling,data,size)==(ssize_t)size);
    CHECK(fsync(other)<0 && errno==EREMOTEIO);
    /* Syncing one file starts both batches. A separate descriptor must
     * still observe its own failure, even if its worker finished first. */
    CHECK(batches()>=before+2);
    int closed=close(extra); CHECK(!closed || errno==EREMOTEIO);
    closed=close(other); CHECK(!closed || errno==EREMOTEIO);
    CHECK(fsync(sibling)<0 && errno==EREMOTEIO);
    contents(sibling,data,size);
    contents(fd,data,size);
    control(endpoint,"writeback-retry");
    CHECK(!fsync(fd)); CHECK(!fsync(sibling)); CHECK(!close(sibling));
    CHECK(!rename("/mnt/first-page","/mnt/first-renamed"));
    CHECK(!close(fd));
    other=test_open_eventually("/other/first-renamed",O_RDONLY); CHECK(other>=0);
    contents(other,data,size);
    CHECK(!close(other)); free(data);
}
static void asynchronous_writes(void)
{
    /* More submitters than either the bounded submit pool or the default
     * workqueue active limit. Synchronous AIO completion must not starve the
     * separate workers responsible for dirty folios and stable-page waits. */
    enum { count=544, unit=4096 };
    aio_context_t context=0;
    struct iocb *calls=calloc(count,sizeof(*calls));
    struct iocb **requests=calloc(count,sizeof(*requests));
    struct io_event *events=calloc(count,sizeof(*events));
    char *data=malloc(count*unit); CHECK(calls && requests && events && data);
    int fd=open("/mnt/buffered-aio",O_CREAT|O_TRUNC|O_RDWR|O_CLOEXEC,0600); CHECK(fd>=0);
    CHECK(!syscall(SYS_io_setup,count,&context));
    for(unsigned i=0;i<count;i++) {
        memset(data+i*unit,'a'+i%26,unit);
        calls[i].aio_data=i;
        calls[i].aio_lio_opcode=IOCB_CMD_PWRITE;
        calls[i].aio_fildes=fd;
        calls[i].aio_buf=(uintptr_t)(data+i*unit);
        calls[i].aio_nbytes=unit;
        calls[i].aio_offset=i*unit;
        calls[i].aio_rw_flags=RWF_DSYNC;
        requests[i]=&calls[i];
    }
    unsigned submitted=0,completed=0;
    while(submitted<count) {
        long n=syscall(SYS_io_submit,context,count-submitted,requests+submitted);
        CHECK(n>0); submitted+=n;
    }
    while(completed<count) {
        struct timespec timeout={.tv_sec=30};
        long n=syscall(SYS_io_getevents,context,1,count-completed,events,&timeout);
        CHECK(n>0);
        for(long i=0;i<n;i++) CHECK(events[i].res==unit && !events[i].res2);
        completed+=n;
    }
    CHECK(!syscall(SYS_io_destroy,context));
    contents(fd,data,count*unit); CHECK(!close(fd));
    free(data); free(events); free(requests); free(calls);
    puts("KSTQR_BUFFERED_AIO_PASS");
}
int main(int argc,char **argv)
{
    const size_t length=3*4096+37;
    char *expected=calloc(1,length); CHECK(expected); CHECK(argc==2);
    setvbuf(stdout,NULL,_IOLBF,0);
    int fd=open("/mnt/buffered-write",O_CREAT|O_TRUNC|O_RDWR|O_CLOEXEC,0600); CHECK(fd>=0);
    /* Decisive negative control: a write-through implementation receives an
     * immediate EREMOTEIO here. Buffered writes must succeed even while the
     * server refuses object mutations; the explicit fsync reports the error. */
    control(argv[1],"writeback-fail");
    for(unsigned n=0;n<64;n++) {
        char data[64]; memset(data,'A'+n%26,sizeof(data));
        CHECK(write(fd,data,sizeof(data))==(ssize_t)sizeof(data));
        memcpy(expected+n*sizeof(data),data,sizeof(data));
    }
    CHECK(pwrite(fd,"tail",4,length-4)==4); memcpy(expected+length-4,"tail",4);
    struct stat st; CHECK(!fstat(fd,&st)); CHECK(st.st_size==(off_t)length);
    CHECK(lseek(fd,0,SEEK_END)==(off_t)length);
    contents(fd,expected,length);
    CHECK(fsync(fd)<0 && errno==EREMOTEIO);
    contents(fd,expected,length);
    control(argv[1],"writeback-retry");
    int err=-1;
    for(unsigned attempt=0;attempt<3;attempt++) {
        err=fsync(fd); if(!err)break; CHECK(errno==EREMOTEIO);
    }
    CHECK(!err); control(argv[1],"writeback-verified");
    int other=test_open_eventually("/other/buffered-write",O_RDONLY|O_CLOEXEC); CHECK(other>=0);
    char *observed=malloc(length); CHECK(observed);
    CHECK(test_pread_eventually(other,observed,length,0,expected)==(ssize_t)length);
    CHECK(!close(other)); free(observed);
    /* An uncached partial page retains its old prefix/suffix. Local extension
     * and sparse zeroes survive subsequent metadata refreshes and writeback. */
    CHECK(!posix_fadvise(fd,0,length,POSIX_FADV_DONTNEED));
    CHECK(pwrite(fd,"patch",5,127)==5); memcpy(expected+127,"patch",5);
    contents(fd,expected,length);
    /* An explicit timestamp following buffered writes must win over the
     * backend publication's automatic mtime update. */
    struct timespec times[2]={{.tv_sec=1000000000,.tv_nsec=123456789},
                            {.tv_sec=1000000001,.tv_nsec=987654321}};
    CHECK(!futimens(fd,times)); CHECK(!fsync(fd)); CHECK(!fstat(fd,&st));
    CHECK(st.st_mtim.tv_sec==times[1].tv_sec && st.st_mtim.tv_nsec==times[1].tv_nsec);
    contents(fd,expected,length);
    CHECK(!ftruncate(fd,4096+19)); CHECK(!ftruncate(fd,length));
    memset(expected+4096+19,0,length-4096-19); contents(fd,expected,length);
    CHECK(!close(fd));
    fd=open("/mnt/buffered-write",O_RDONLY|O_CLOEXEC); CHECK(fd>=0); contents(fd,expected,length); CHECK(!close(fd));
    free(expected);
    close_publication(argv[1]);
    first_page_publication(argv[1]);
    dirty_coherence(argv[1]);
    asynchronous_writes();
    puts("KSTQR_BUFFERED_WRITE_PASS");
    return 0;
}
