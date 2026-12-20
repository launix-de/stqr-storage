# SPDX-License-Identifier: GPL-3.0-only
import os
from pathlib import Path
import shlex
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]

class PAM(unittest.TestCase):
    def test_password_session_lifetime_and_auth_failure(self):
        cflags = shlex.split(os.environ.get('PAM_CFLAGS', ''))
        if not cflags and not Path('/usr/include/security/pam_modules.h').exists():
            self.skipTest('libpam development headers required (or set PAM_CFLAGS)')
        with tempfile.TemporaryDirectory(prefix='stqr-pam-test-') as tmp:
            d = Path(tmp)
            helper = d / 'helper'
            helper.write_text('#!/bin/sh\n[ "$2" = -- ] || exit 1\n[ "$3" = unavailable ] && exit 75\n[ "$3" = local-user ] && exit 77\n[ "$3" = test-user ] || exit 1\nread -r secret || :\ncase "$1" in check|open) [ "$secret" = test-password ] || exit 1;; esac\nprintf "%s\\n" "$1" >> "' + str(d / 'actions') + '"\n')
            helper.chmod(0o700)
            module = d / 'pam_stqr.so'
            subprocess.run(['cc', '-std=c11', '-Wall', '-Wextra', '-Werror', '-fPIC', '-shared',
                *cflags, '-DHELPER="' + str(helper) + '"', '-o', str(module), str(ROOT / 'pam/pam_stqr.c'), '-l:libpam.so.0'], check=True)
            for service in ('stqr-test', 'sudo', 'sudo-i'):
                (d / service).write_text(f'auth required {module}\nsession required {module}\n')
            (d / 'local-test').write_text(f'auth [success=done ignore=ignore default=die] {module}\nauth required pam_permit.so\nsession [success=ok cred_unavail=ignore default=bad] {module}\nsession required pam_permit.so\n')
            harness = d / 'test.c'
            harness.write_text(r'''
#define _GNU_SOURCE
#include <security/pam_appl.h>
#include <stdlib.h>
#include <string.h>
static int conv(int n,const struct pam_message **m,struct pam_response **r,void *data){
 (void)m;*r=calloc(n,sizeof(**r));for(int j=0;j<n;j++)(*r)[j].resp=strdup(data);return PAM_SUCCESS;
}
int main(int argc,char **argv){
 if(argc<3||argc>5)return 2;struct pam_conv c={conv,argv[2]};pam_handle_t *p=NULL;
 int e=pam_start_confdir(argc==5?argv[4]:"stqr-test",argc>=4?argv[3]:"test-user",&c,argv[1],&p);if(e)return 3;
 e=pam_authenticate(p,0);
 /* sudo authenticates its invoking user, then switches PAM_USER for session. */
 if(!e&&argc==5)e=pam_set_item(p,PAM_USER,"root");
 if(!e)e=pam_open_session(p,0);if(!e)e=pam_close_session(p,0);
 pam_end(p,e);
 if(argc==4&&!strcmp(argv[3],"unavailable"))return e==PAM_AUTHINFO_UNAVAIL?0:1;
 return e?1:0;
}
''')
            exe = d / 'test'
            subprocess.run(['cc', *cflags, '-o', str(exe), str(harness), '-l:libpam.so.0'], check=True)
            self.assertEqual(subprocess.run([str(exe), str(d), 'test-password']).returncode, 0)
            self.assertEqual(subprocess.run([str(exe), str(d), 'test-password', 'unavailable']).returncode, 0)
            self.assertEqual((d / 'actions').read_text().splitlines(), ['check', 'open', 'close'])
            self.assertNotEqual(subprocess.run([str(exe), str(d), 'wrong-password']).returncode, 0)
            self.assertNotEqual(subprocess.run([str(exe), str(d), 'test-password', '--help']).returncode, 0)
            self.assertNotIn('password', (d / 'actions').read_text())
            self.assertEqual(subprocess.run([str(exe), str(d), 'local-password', 'local-user', 'local-test']).returncode, 0)
            before_root = (d / 'actions').read_text()
            self.assertEqual(subprocess.run([str(exe), str(d), 'local-password', 'root', 'local-test']).returncode, 0)
            self.assertEqual((d / 'actions').read_text(), before_root)
            self.assertNotEqual(subprocess.run([str(exe), str(d), 'wrong-password', 'test-user', 'local-test']).returncode, 0)
            for service in ('sudo', 'sudo-i'):
                (d / 'actions').unlink(missing_ok=True)
                self.assertEqual(subprocess.run([str(exe), str(d), 'test-password', 'test-user', service]).returncode, 0)
                self.assertEqual((d / 'actions').read_text().splitlines(), ['check'])
                (d / 'actions').unlink(missing_ok=True)
                self.assertNotEqual(subprocess.run([str(exe), str(d), 'wrong-password', 'test-user', service]).returncode, 0)
                self.assertFalse((d / 'actions').exists())
