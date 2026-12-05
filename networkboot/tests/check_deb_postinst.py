#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-3.0-only
"""Exercise the packaged configure hook twice with a simulated DKMS state."""

import os
from pathlib import Path
import subprocess
import sys
import tempfile


def main(package):
    control = subprocess.check_output(['dpkg-deb', '--ctrl-tarfile', package])
    postinst = subprocess.run(
        ['tar', '-xOf', '-', './postinst'], input=control, stdout=subprocess.PIPE,
        check=True,
    ).stdout.decode()
    with tempfile.TemporaryDirectory(prefix='stqr-deb-hook-') as tmp:
        root = Path(tmp)
        headers = root / 'Makefile'
        headers.touch()
        # Substitute only host-specific paths so the packaged hook can run unprivileged.
        postinst = postinst.replace('"/lib/modules/$kernel/build/Makefile"', '"$TEST_KERNEL_HEADERS"')
        postinst = postinst.replace('"/var/lib/dkms/', '"$TEST_DKMS_ROOT/')
        hook = root / 'postinst'
        hook.write_text(postinst)
        mock = root / 'mock'
        mock.write_text('''#!/bin/sh
case "${0##*/}" in
    uname) echo test-kernel ;;
    dkms)
        case "$1" in
            status)
                if [ -e "$TEST_INSTALLED" ]; then
                    echo 'stqr-kstqr/test-version, test-kernel, x86_64: installed'
                elif [ -e "$TEST_BUILT" ]; then
                    echo 'stqr-kstqr/test-version, test-kernel, x86_64: built'
                fi ;;
            install)
                [ -e "$TEST_BUILT" ] && [ ! -e "$TEST_INSTALLED" ] || exit 5
                touch "$TEST_INSTALLED"
                echo install >> "$TEST_LOG" ;;
            build)
                [ ! -e "$TEST_BUILT" ] || exit 3
                touch "$TEST_BUILT"
                echo build >> "$TEST_LOG" ;;
            add) echo add >> "$TEST_LOG" ;;
            *) exit 2 ;;
        esac ;;
    modprobe|pam-auth-update|systemctl) : ;;
    *) exit 2 ;;
esac
''')
        mock.chmod(0o755)
        for name in ('uname', 'dkms', 'modprobe', 'pam-auth-update', 'systemctl'):
            (root / name).symlink_to(mock)
        env = dict(os.environ, PATH=f'{root}:' + os.environ['PATH'],
                   TEST_KERNEL_HEADERS=str(headers), TEST_DKMS_ROOT=str(root / 'dkms'),
                   TEST_BUILT=str(root / 'built'), TEST_INSTALLED=str(root / 'installed'),
                   TEST_LOG=str(root / 'log'))
        for _ in range(2):
            subprocess.run(['/bin/sh', str(hook), 'configure'], env=env, check=True)
        assert (root / 'log').read_text().splitlines() == ['add', 'build', 'install']
        (root / 'installed').unlink()
        subprocess.run(['/bin/sh', str(hook), 'configure'], env=env, check=True)
        assert (root / 'log').read_text().splitlines() == ['add', 'build', 'install', 'add', 'install']


if __name__ == '__main__':
    main(sys.argv[1])
