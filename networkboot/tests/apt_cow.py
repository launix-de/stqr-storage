#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-3.0-only
"""Two temporary test-boot sessions, with a package repository carried in RAM."""
import argparse
from contextlib import contextmanager
import gzip
import hashlib
import json
import os
import re
from pathlib import Path
import runpy
import shutil
import subprocess
import sys
import tempfile
import time

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
from apt_guest import PACKAGE, SERVICE

boot = runpy.run_path(str(HERE.parent / 'test-boot'))


def sha(data):
    return hashlib.sha256(data).hexdigest()


def fixture(dest):
    repo = dest / 'repo'
    repo.mkdir(parents=True)
    manifest = {}
    for version in ('1.0', '2.0'):
        data = (f'fixture {version}\n' * 1024).encode()
        unit = f"""[Unit]
Description=STQR package fixture {version}
[Service]
Type=oneshot
RemainAfterExit=yes
ExecStart=/bin/cp /usr/share/{PACKAGE}/current /run/stqr-apt-started
""".encode()
        manifest[version] = {'hash': sha(data), 'unit': sha(unit)}
        with tempfile.TemporaryDirectory() as temp:
            tree = Path(temp)
            (tree / 'DEBIAN').mkdir()
            (tree / 'DEBIAN').chmod(0o755)
            (tree / 'DEBIAN/control').write_text(f"""Package: {PACKAGE}
Version: {version}
Architecture: all
Maintainer: Test <test@example.invalid>
Description: STQR disposable COW upgrade fixture
""")
            payload = tree / 'usr/share' / PACKAGE
            payload.mkdir(parents=True)
            (payload / ('revision-' + version)).write_bytes(data)
            (payload / 'current').symlink_to('revision-' + version)
            units = tree / 'usr/lib/systemd/system'
            units.mkdir(parents=True)
            (units / SERVICE).write_bytes(unit)
            subprocess.run(['dpkg-deb', '--root-owner-group', '--build', tree, repo / (version + '.deb')],
                           env=dict(os.environ, SOURCE_DATE_EPOCH='1700000000'), check=True,
                           stdout=subprocess.DEVNULL)
    index = subprocess.check_output(['dpkg-scanpackages', '--multiversion', '.', '/dev/null'], cwd=repo)
    (repo / 'Packages').write_bytes(index)
    (dest / 'manifest.json').write_text(json.dumps(manifest))
    shutil.copyfile(HERE / 'apt_guest.py', dest / 'apt_guest.py')


def inject(work, initrd, phase):
    # Only the just-fetched private boot cache changes. Preserve the published
    # init-bottom sequence, including the move of /dev to the final root.
    extracted = work / 'extracted'
    subprocess.run(['unmkinitramfs', initrd, extracted], check=True)
    order, = extracted.glob('**/scripts/init-bottom/ORDER')
    tree = work / 'append'
    fixture(tree / 'stqr-apt')
    for path in (tree / 'stqr-apt').rglob('*'):
        path.chmod(0o755 if path.is_dir() else 0o644)
    (tree / 'stqr-apt').chmod(0o755)
    script = tree / 'scripts/init-bottom/ORDER'
    script.parent.mkdir(parents=True)
    script.write_bytes(f"""mkdir -p /run/systemd/system/multi-user.target.wants
cp -R /stqr-apt /run/
cat >/run/systemd/system/stqr-upgrade.service <<'UNIT'
[Unit]
Description=Disposable STQR upgrade regression
[Service]
Type=oneshot
TimeoutStartSec=600
ExecStart=/usr/bin/python3 /run/stqr-apt/apt_guest.py {phase}
UNIT
ln -s ../stqr-upgrade.service /run/systemd/system/multi-user.target.wants/stqr-upgrade.service
""".encode() + order.read_bytes())
    names = ''.join(str(p.relative_to(tree)) + '\n' for p in sorted(tree.rglob('*')))
    archive = subprocess.check_output(['cpio', '--quiet', '-o', '-H', 'newc', '-R', '0:0'],
                                      cwd=tree, input=names.encode())
    with initrd.open('ab') as out:
        out.write(gzip.compress(archive, mtime=0))


@contextmanager
def staging(parent):
    work = Path(tempfile.mkdtemp(prefix='stqr-apt-', dir=parent)).resolve()
    try:
        yield work
    finally:
        if any((work / 'gateway/uppers').glob('*.json')):
            print('Gateway cleanup pending. Recovery records retained in', work, file=sys.stderr)
        else:
            shutil.rmtree(work)


def verdict(raw, phase):
    lines = raw.decode(errors='replace').splitlines()
    markers = [line[line.index('STQR_APT '):].strip() for line in lines if 'STQR_APT ' in line]
    if markers != [f'STQR_APT {phase} PASS']:
        steps = re.findall(r'APT_STEP ([a-z0-9.-]+)', raw.decode(errors='replace'))
        detail = steps[-1] if steps else 'boot'
        if len(markers) == 1 and re.fullmatch(r"STQR_APT [a-z]+ FAIL [a-zA-Z0-9 =:',.()_-]{1,200}", markers[0]):
            detail = markers[0]
        raise RuntimeError(f'{phase} expected PASS, last observation {detail}')
    return markers[0]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('bucket')
    parser.add_argument('--config', default=HERE.parent / 'admin.json')
    parser.add_argument('--work-dir', default='/var/tmp')
    args = parser.parse_args()
    base = None
    for phase in ('upgrade', 'sibling'):
        print('Starting temporary PXE guest', phase, flush=True)
        with staging(args.work_dir) as work:
            with boot['overlay_gateway'](args.config, args.bucket, work, serial=True) as url:
                initrd, = (work / 'gateway').glob('*/initrd.img')
                if base is not None and base != initrd.parent.name:
                    raise RuntimeError('base release changed between boots')
                base = initrd.parent.name
                inject(work, initrd, phase)
                mac = boot['default_mac']()
                with tempfile.NamedTemporaryFile(dir=work, prefix="serial-") as serial:
                    try:
                        subprocess.run(['qemu-system-x86_64', '-machine', 'accel=kvm:tcg',
                                        '-m', '4096', '-smp', '2', '-display', 'none', '-no-reboot',
                                        '-serial', 'stdio', '-monitor', 'none', '-boot', 'n',
                                        '-nic', f'user,model=virtio-net-pci,mac={mac},bootfile={url}'],
                                       stdin=subprocess.DEVNULL, stdout=serial, timeout=1200, check=True)
                    finally:
                        # Keep the gateway reaper alive for a slow clone deletion.
                        # QEMU has exited, so the kernel claim socket is closed.
                        deadline = time.monotonic() + 120
                        while any((work / 'gateway/uppers').glob('*.json')) and time.monotonic() < deadline:
                            time.sleep(1)
                        serial.seek(0)
                        result = verdict(serial.read(), phase)
        print(result, flush=True)


if __name__ == '__main__':
    main()
