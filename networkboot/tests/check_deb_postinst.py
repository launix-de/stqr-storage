#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-3.0-only
"""Exercise the packaged configure hook twice with a simulated DKMS state."""

import os
from pathlib import Path
import subprocess
import sys
import tempfile


def main(package):
    version = subprocess.check_output(['dpkg-deb', '--field', package, 'Version'], text=True).strip()
    control = subprocess.check_output(['dpkg-deb', '--ctrl-tarfile', package])
    postinst = subprocess.run(
        ['tar', '-xOf', '-', './postinst'], input=control, stdout=subprocess.PIPE,
        check=True,
    ).stdout.decode()
    with tempfile.TemporaryDirectory(prefix='stqr-deb-hook-') as tmp:
        root = Path(tmp)
        subprocess.run(['dpkg-deb', '-x', package, str(root / 'payload')], check=True)
        module_source = root / 'payload' / 'usr' / 'src' / f'stqr-kstqr-{version}' / 'kernel' / 'kstqr' / 'vfs.c'
        assert f'MODULE_VERSION("{version}");' in module_source.read_text()
        headers = root / 'Makefile'
        headers.touch()
        # Substitute only host-specific paths so the packaged hook can run unprivileged.
        postinst = postinst.replace('"/lib/modules/$kernel/build/Makefile"', '"$TEST_KERNEL_HEADERS"')
        postinst = postinst.replace('"/lib/modules/$kernel"', '"$TEST_MODULE_TREE"')
        postinst = postinst.replace('"/var/lib/dkms/', '"$TEST_DKMS_ROOT/')
        postinst = postinst.replace('/sys/module/kstqr', '"$TEST_RUNNING"')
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
                touch "$TEST_MODULE_FILE"
                echo install >> "$TEST_LOG" ;;
            build)
                [ ! -e "$TEST_BUILT" ] || exit 3
                touch "$TEST_BUILT"
                echo build >> "$TEST_LOG" ;;
            uninstall)
                rm -f "$TEST_INSTALLED" "$TEST_BAD_VERSION"
                rm -f "$TEST_MODULE_FILE"
                echo uninstall >> "$TEST_LOG" ;;
            add) echo add >> "$TEST_LOG" ;;
            *) exit 2 ;;
        esac ;;
    modinfo)
        if [ -e "$TEST_BAD_VERSION" ]; then
            echo 0.1.5
        elif [ -e "$TEST_INSTALLED" ]; then
            echo "$TEST_MODULE_VERSION"
        fi ;;
    findmnt) test -e "$TEST_RUNNING/active" ;;
    modprobe)
        if [ "$1" = -r ]; then
            rm -f "$TEST_RUNNING/version"
        elif [ ! -f "$TEST_RUNNING/version" ]; then
            mkdir -p "$TEST_RUNNING"
            echo "$TEST_MODULE_VERSION" > "$TEST_RUNNING/version"
        fi ;;
    pam-auth-update|systemctl) : ;;
    *) exit 2 ;;
esac
''')
        mock.chmod(0o755)
        for name in ('uname', 'dkms', 'modinfo', 'findmnt', 'modprobe', 'pam-auth-update', 'systemctl'):
            (root / name).symlink_to(mock)
        env = dict(os.environ, PATH=f'{root}:' + os.environ['PATH'],
                   TEST_KERNEL_HEADERS=str(headers), TEST_DKMS_ROOT=str(root / 'dkms'),
                   TEST_BUILT=str(root / 'built'), TEST_INSTALLED=str(root / 'installed'),
                   TEST_BAD_VERSION=str(root / 'bad-version'),
                   TEST_MODULE_TREE=str(root / 'modules'),
                   TEST_MODULE_FILE=str(root / 'modules' / 'kstqr.ko'),
                   TEST_RUNNING=str(root / 'running'), TEST_MODULE_VERSION=version, TEST_LOG=str(root / 'log'))
        (root / 'modules').mkdir()
        for _ in range(2):
            subprocess.run(['/bin/sh', str(hook), 'configure'], env=env, check=True)
        assert (root / 'log').read_text().splitlines() == ['add', 'build', 'install']
        running = root / 'running'
        (running / 'version').write_text(version.split('+')[0] + '+gitold')
        (running / 'active').touch()
        assert subprocess.run(['/bin/sh', str(hook), 'configure'], env=env).returncode != 0
        assert (running / 'version').read_text().endswith('+gitold')
        (running / 'active').unlink()
        subprocess.run(['/bin/sh', str(hook), 'configure'], env=env, check=True)
        assert (running / 'version').read_text().strip() == version
        (root / 'installed').unlink()
        subprocess.run(['/bin/sh', str(hook), 'configure'], env=env, check=True)
        assert (root / 'log').read_text().splitlines() == ['add', 'build', 'install', 'add', 'install']
        (root / 'bad-version').touch()
        subprocess.run(['/bin/sh', str(hook), 'configure'], env=env, check=True)
        assert (root / 'log').read_text().splitlines()[-3:] == ['uninstall', 'add', 'install']
        (root / 'modules' / 'extra').mkdir()
        (root / 'modules' / 'extra' / 'kstqr.ko.xz').touch()
        assert subprocess.run(['/bin/sh', str(hook), 'configure'], env=env,
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode != 0


if __name__ == '__main__':
    main(sys.argv[1])
