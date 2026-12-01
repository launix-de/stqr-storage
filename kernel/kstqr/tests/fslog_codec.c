// SPDX-License-Identifier: GPL-3.0-only
#include "../fslog_codec.h"
#include <assert.h>
#include <errno.h>
#include <stdio.h>
#include <string.h>
int main(void)
{
    unsigned char id[32];
    char name[33];
    assert(!ks_log_encode("abc", 3, id));
    assert(!memcmp(id, "abc\0", 4));
    assert(ks_log_decode(id, name) == 3 && !strcmp(name, "abc"));
    assert(!ks_log_encode("12345678901234567890123456789012", 32, id));
    assert(ks_log_decode(id, name) == 32);
    assert(ks_log_encode("123456789012345678901234567890123", 33, id) == -ENAMETOOLONG);
    assert(ks_log_encode("", 0, id) == -EINVAL);
    assert(ks_log_encode(".", 1, id) == -EINVAL);
    assert(ks_log_encode("..", 2, id) == -EINVAL);
    assert(ks_log_encode("a/b", 3, id) == -EINVAL);
    assert(ks_log_encode("a\0b", 3, id) == -EINVAL);
    memset(id, 0, 32);
    assert(ks_log_decode(id, name) == -EINVAL);
    id[0] = 'a';
    id[2] = 'b';
    assert(ks_log_decode(id, name) == -EINVAL);
    puts("FSLOG_CODEC_PASS");
    return 0;
}
