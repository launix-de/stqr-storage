#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-3.0-only
"""Run only in the temporary PXE guest. Never print raw dpkg or boot logs."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys

ROOT = Path('/run/stqr-apt')
PACKAGE = 'stqr-apt-fixture'
SERVICE = PACKAGE + '.service'
DATA = Path('/usr/share') / PACKAGE
UNIT = Path('/usr/lib/systemd/system') / SERVICE
MARKER = Path('/run/stqr-apt-started')


def expect(step, want, seen):
    if seen != want:
        raise ValueError(f'{step} expected={want!r} observed={seen!r}')


def run(step, *args, codes=(0,)):
    with open('/dev/ttyS0', 'w') as tty:
        print('APT_STEP', step, file=tty)
    result = subprocess.run(args, capture_output=True, timeout=180, text=True,
                            env=dict(os.environ, LC_ALL='C', DEBIAN_FRONTEND='noninteractive'))
    if result.returncode not in codes:
        # Keep only numeric status. Never include machine-specific apt output.
        categories = ('Hash Sum mismatch', 'No space left', 'Permission denied',
                      'Input/output error', 'Operation not supported', 'Could not get lock',
                      'unable to make backup link', 'Read-only file system', 'not found')
        reason = next((msg for msg in categories if msg in result.stderr + result.stdout), 'exit')
        raise ValueError(f'{step} expected={codes} observed={result.returncode} {reason}')
    return result.stdout.strip()


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest() if path.is_file() else 'absent'


def check(label, manifest, version=None):
    status = run(label + '-query', 'dpkg-query', '-W', '-f=${Status} ${Version}', PACKAGE,
                 codes=(0, 1))
    expect(label + '-version', 'install ok installed ' + version if version else '', status)
    audit = run(label + '-audit', 'dpkg', '--audit')
    expect(label + '-audit-lines', 0, len(audit.splitlines()))
    run(label + '-dependencies', 'apt-get', 'check')
    pending = [p for p in Path('/var/lib/dpkg/updates').iterdir() if p.name.isdigit()]
    expect(label + '-pending', 0, len(pending))
    if version is None:
        for path in (DATA, UNIT, MARKER):
            expect(label + '-' + path.name, False, os.path.lexists(path))
        return
    record = manifest[version]
    expect(label + '-unit', record['unit'], digest(UNIT))
    expect(label + '-files', ['current', 'revision-' + version], sorted(p.name for p in DATA.iterdir()))
    expect(label + '-link', 'revision-' + version, os.readlink(DATA / 'current'))
    expect(label + '-hash', record['hash'], digest(DATA / 'current'))
    expect(label + '-verify', 0, len(run(label + '-verify', 'dpkg', '--verify', PACKAGE).splitlines()))
    run(label + '-active', 'systemctl', 'is-active', '--quiet', SERVICE)
    expect(label + '-started', record['hash'], digest(MARKER))


def exercise(phase):
    expect('mount', 'kstqr', run('findmnt', 'findmnt', '-n', '-o', 'FSTYPE', '/'))
    manifest = json.loads((ROOT / 'manifest.json').read_text())
    check(phase + '-clean', manifest)
    if phase == 'sibling':
        return
    source = ROOT / 'fixture.list'
    source.write_text('deb [trusted=yes] file:/run/stqr-apt/repo ./\n')
    # A standalone source must not trigger the image's unrelated AppStream,
    # command-not-found or external repository refresh hooks.
    config = ROOT / 'apt.conf'
    config.write_text('Dir::Etc::parts "-";\nDir::Etc::main "-";\n')
    os.environ['APT_CONFIG'] = str(config)
    apt = ['apt-get', '-o', 'Dir::Etc::sourcelist=' + str(source),
           '-o', 'Dir::Etc::sourceparts=-', '-o', 'Dir::State::lists=/run/stqr-apt/lists',
           '-o', 'Acquire::Languages=none', '-o', 'APT::Update::Error-Mode=any',
           '-o', 'Dir::Cache::archives=/run/stqr-apt/archives', '-y']
    for name in ('lists', 'archives'):
        (ROOT / name / 'partial').mkdir(parents=True)
    run('index', *apt, 'update')
    for version in ('1.0', '2.0'):
        run('install-' + version, *apt, 'install', '--no-install-recommends', PACKAGE + '=' + version)
        run('reload', 'systemctl', 'daemon-reload')
        run('restart', 'systemctl', 'restart', SERVICE)
        check('installed-' + version, manifest, version)


if __name__ == '__main__':
    phase = sys.argv[1]
    if phase not in ('upgrade', 'sibling') or Path(__file__) != ROOT / 'apt_guest.py':
        raise SystemExit('requires the disposable test-boot fixture')
    try:
        exercise(phase)
        result = 'PASS'
    except subprocess.TimeoutExpired as exc:
        result = 'FAIL ' + Path(exc.cmd[0]).name + ' expected=completion observed=timeout'
    except ValueError as exc:
        result = 'FAIL ' + str(exc)
    except Exception as exc:
        result = 'FAIL expected=success observed=' + type(exc).__name__
    with open('/dev/ttyS0', 'w') as serial:
        print('STQR_APT', phase, result, file=serial, flush=True)
    subprocess.run(['systemctl', '--no-block', 'poweroff'], check=True)
