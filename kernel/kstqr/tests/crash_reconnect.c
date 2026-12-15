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
#include <unistd.h>
#include "subscription_wait.h"
#define CHECK(x) do{if(!(x)){fprintf(stderr,"KSTQR_RECONNECT_LINE_%d_ERRNO_%d: %s (%s)\n",__LINE__,errno,#x,strerror(errno));exit(1);}}while(0)
static void control(const char *base,const char *action){
 char url[512];int status;snprintf(url,sizeof(url),"%s/__kstqr_test/%s",base,action);
 pid_t child=fork();CHECK(child>=0);if(!child){execl("/bin/busybox","wget","-q","-O","/dev/null",url,NULL);_exit(127);}
 CHECK(waitpid(child,&status,0)==child&&WIFEXITED(status)&&!WEXITSTATUS(status));
}
/* A desktop editor replaces a document while another process opens it.
 * Existing descriptors must continue to refer to the unlinked inode. */
static char read_document(int fd)
{
    char bytes[8193];
    CHECK(pread(fd, bytes, sizeof(bytes), 0) == 8192);
    CHECK(bytes[0] == 'A' || bytes[0] == 'B');
    for (size_t i = 1; i < 8192; i++)
        CHECK(bytes[i] == bytes[0]);
    return bytes[0];
}

static char open_document(void)
{
    int fd = open("/mnt/document", O_RDONLY);
    CHECK(fd >= 0);
    char version = read_document(fd);
    CHECK(!close(fd));
    return version;
}

static void save_document(void)
{
    int dir = open("/mnt", O_RDONLY | O_DIRECTORY);
    int old = openat(dir, "document", O_CREAT | O_EXCL | O_RDWR, 0600);
    char bytes[8192];
    CHECK(dir >= 0 && old >= 0);
    memset(bytes, 'A', sizeof(bytes));
    CHECK(write(old, bytes, sizeof(bytes)) == sizeof(bytes) && !fsync(old));
    int ready[2];
    CHECK(!pipe(ready));
    pid_t pid = fork();
    CHECK(pid >= 0);
    if (!pid) {
        close(ready[0]);
        CHECK(open_document() == 'A');
        CHECK(write(ready[1], "!", 1) == 1);
        double deadline = test_monotonic() + 10;
        while (open_document() == 'A')
            CHECK(test_monotonic() < deadline);
        _exit(0);
    }
    close(ready[1]);
    CHECK(read(ready[0], bytes, 1) == 1);
    close(ready[0]);
    int temp = openat(dir, "document.tmp", O_CREAT | O_EXCL | O_RDWR, 0600);
    CHECK(temp >= 0);
    memset(bytes, 'B', sizeof(bytes));
    CHECK(write(temp, bytes, sizeof(bytes)) == sizeof(bytes));
    CHECK(!fsync(temp) && !close(temp));
    CHECK(!renameat(dir, "document.tmp", dir, "document") && !fsync(dir));
    int status;
    CHECK(waitpid(pid, &status, 0) == pid && WIFEXITED(status) && !WEXITSTATUS(status));
    CHECK(read_document(old) == 'A');
    CHECK(!ftruncate(old, 0) && !close(old));
    CHECK(open_document() == 'B');
    CHECK(!close(dir));
}

struct mapped_file {
    int fd;
    size_t length;
    const unsigned char *view;
};

static struct mapped_file map_fixture(const char *path, int executable)
{
    unsigned char page[4096];
    int source = executable ? open("/bin/busybox", O_RDONLY) : -1;
    int output = open(path, O_CREAT | O_EXCL | O_WRONLY, 0700);
    CHECK(output >= 0);
    size_t length = 0;
    if (executable) {
        CHECK(source >= 0);
        ssize_t n;
        while ((n = read(source, page, sizeof(page))) > 0) {
            CHECK(write(output, page, n) == n);
            length += n;
        }
        CHECK(!n && !close(source));
    } else {
        for (size_t i = 0; i < sizeof(page); i++) page[i] = i % 251;
        CHECK(write(output, page, sizeof(page)) == sizeof(page));
        length = sizeof(page);
    }
    CHECK(length && !fsync(output) && !close(output));
    int fd = open(path, O_RDONLY);
    CHECK(fd >= 0);
    const unsigned char *view = mmap(NULL, length, PROT_READ | (executable ? PROT_EXEC : 0),
                                     MAP_PRIVATE, fd, 0);
    CHECK(view != MAP_FAILED);
    CHECK(view[0] == (executable ? 0x7f : 0));
    CHECK(!madvise((void *)view, length, MADV_DONTNEED));
    CHECK(!posix_fadvise(fd, 0, 0, POSIX_FADV_DONTNEED));
    return (struct mapped_file){fd, length, view};
}

static void check_mapping(struct mapped_file file, int executable)
{
    unsigned char expected[4096];
    int source = executable ? open("/bin/busybox", O_RDONLY) : -1;
    CHECK(!kill(1, 0));
    for (size_t at = 0; at < file.length; at += sizeof(expected)) {
        size_t n = file.length - at;
        if (n > sizeof(expected)) n = sizeof(expected);
        if (executable)
            CHECK(pread(source, expected, n, at) == (ssize_t)n);
        else
            for (size_t i = 0; i < n; i++) expected[i] = i % 251;
        CHECK(!memcmp(file.view + at, expected, n));
    }
    if (executable) CHECK(!close(source));
    CHECK(!munmap((void *)file.view, file.length) && !close(file.fd));
}

int main(int argc,char **argv){
 struct mapped_file program = map_fixture("/mnt/mapped-program", 1);
 struct mapped_file mapping = map_fixture("/mnt/mapped-data", 0);
 CHECK(argc==2);int fd=open("/mnt/rollback-file",O_CREAT|O_TRUNC|O_RDWR,0600);CHECK(fd>=0);
 CHECK(!ftruncate(fd,4096));CHECK(pwrite(fd,"durable",7,0)==7);CHECK(!fsync(fd));
 int small=open("/mnt/truncate-test",O_CREAT|O_EXCL|O_RDWR,0600);CHECK(small>=0);
 CHECK(write(small,"abc",3)==3);CHECK(!fsync(small));
 /* Even a read-only mount creates accepted pin/unpin receipts. Keep one
  * unconfirmed prefix on that connection before replacing the server boot. */
 int readonly=open("/readonly/go.txt",O_RDONLY);CHECK(readonly>=0);
 char readonly_data[32];CHECK(read(readonly,readonly_data,sizeof(readonly_data))>0);
 CHECK(!close(readonly));
 save_document();
 control(argv[1],"checkpoint-image");
 CHECK(!ftruncate(fd,8192));CHECK(pwrite(fd,"unconfirmed",11,0)==11);
 /* Test rollback of server-accepted bytes, not unsubmitted dirty cache data.
  * sync_file_range publishes and waits for writeback without a disk fence. */
 CHECK(!sync_file_range(fd,0,0,SYNC_FILE_RANGE_WAIT_BEFORE|SYNC_FILE_RANGE_WRITE|SYNC_FILE_RANGE_WAIT_AFTER));
 struct stat st;CHECK(!fstat(fd,&st)&&st.st_size==8192);
 /* Lose the reply to a different inode's CAS across an epoch change.
  * The client cannot certify or blindly replay that particular write. */
 control(argv[1],"restart-on-cas");
 CHECK(ftruncate(fd,8193)==-1 && errno==ESTALE);
 double end=test_monotonic()+4;
 do{if(!fstat(fd,&st)&&st.st_size==4096)break;usleep(1000);}while(test_monotonic()<end);
 CHECK(st.st_size==4096);
 char data[16];CHECK(test_pread_eventually(fd,data,7,0,"durable")==7);
 check_mapping(program, 1);
 check_mapping(mapping, 0);
 CHECK(!kill(1, 0));
 puts("KSTQR_RESTART_MAPPING_PASS");
 /* The earlier explicit fsync established the saved image. Later normal
  * writes/intents were only accepted, so rollback may discard them; reconnect
  * must preserve the saved bytes and never certify lost accepted marks. */
 int sync_result=fsync(fd);CHECK(sync_result<0&&(errno==ESTALE||errno==EIO));
 /* A fresh full comparison on another open inode must still work. */
 struct stat before,after;
 CHECK(!fstat(small,&before)&&before.st_size==3);
 CHECK(!ftruncate(small,0));
 CHECK(!stat("/mnt/truncate-test",&after)&&after.st_ino==before.st_ino&&after.st_size==0);
 CHECK(!close(small));
 puts("KSTQR_TRUNCATE_RESTART_PASS");
 CHECK(open_document()=='B');
 puts("KSTQR_ATOMIC_SAVE_PASS");
 CHECK(!ftruncate(fd,3));
 CHECK(!close(fd));
 /* Losing that old prefix must not permanently veto fresh live pin/unpin
  * operations: ordinary opens/reads/closes never promised crash durability. */
 for(unsigned reopened=0;reopened<2;reopened++) {
  readonly=open("/readonly/go.txt",O_RDONLY);CHECK(readonly>=0);
  CHECK(read(readonly,readonly_data,sizeof(readonly_data))>0);CHECK(!close(readonly));
 }
 int fresh=open("/mnt/after-restart",O_CREAT|O_TRUNC|O_RDWR,0600);CHECK(fresh>=0);
 CHECK(write(fresh,"fresh",5)==5);CHECK(pread(fresh,data,5,0)==5&&!memcmp(data,"fresh",5));
 /* The uncertain old prefix is still not silently acknowledged by fsync. */
 sync_result=fsync(fresh);CHECK(sync_result<0&&(errno==ESTALE||errno==EIO));
 CHECK(!close(fresh));puts("KSTQR_CRASH_RECONNECT_PASS");return 0;
}
