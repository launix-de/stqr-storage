#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-3.0-only
"""Reject any code that stages data in /tmp or the system temporary directory.

STQR never buffers payload, metadata or requests outside its volumes. Data is
reserved in the target volume and written there directly (mmap/positioned
writes, synced only when the client asks); reads stream from the volume
without copies. RAM use is bounded by the maxram setting and per-connection
in-flight budgets, which apply backpressure instead of spilling anywhere.

A temporary file in /tmp (or $TMPDIR, os.TempDir(), tmpfile(), ...) bypasses
all of that: it is frequently tmpfs (hidden RAM use), it escapes bucket and
user quotas and maxram, one client can fill it and take the node down, it
duplicates every byte, and crash recovery cannot account for it.

Tests are covered too: CI points TMPDIR away from /tmp, and no code may name
/tmp literally. Atomic replacement files next to their target (an explicit,
non-empty directory) are fine.
"""
import re
import subprocess
import sys

WHY = __doc__.strip()

SKIP = re.compile(r'(\.md$|^benchmarks/|^docs/|node_modules/|package-lock\.json$|^tools/ci/no-tmp\.py$|\.(png|jpg|svg|ico|woff2?|gz|xz|iso|img|bin)$)')
LITERAL_TMP = re.compile(r'(?<![\w./~-])/tmp(?![\w-])')
# Tests may use TMPDIR-based helpers (t.TempDir, TemporaryDirectory): CI moves
# TMPDIR out of /tmp. They may never name /tmp literally.
TEST = re.compile(r'(_test\.go$|\.test\.m?js$|_test\.mjs$|(^|/)tests?/|(^|/)test_[^/]*\.py$)')
GO = [
    (re.compile(r'\bos\.CreateTemp\(\s*""'), 'os.CreateTemp("") uses the system temp dir'),
    (re.compile(r'\bos\.MkdirTemp\(\s*""'), 'os.MkdirTemp("") uses the system temp dir'),
    (re.compile(r'\bos\.TempDir\('), 'os.TempDir() is the system temp dir'),
    (re.compile(r'\bioutil\.Temp(File|Dir)\(\s*""'), 'ioutil temp helpers use the system temp dir'),
]
C = [
    (re.compile(r'\b(tmpfile|tmpnam|tempnam)\s*\('), 'C temp helpers use the system temp dir'),
    (re.compile(r'\bP_tmpdir\b'), 'P_tmpdir is the system temp dir'),
]
PY_TEMP = re.compile(r'\btempfile\.(mkstemp|mkdtemp|NamedTemporaryFile|TemporaryFile|TemporaryDirectory|SpooledTemporaryFile)\(([^)]*)')
PY_GETTEMP = re.compile(r'\btempfile\.gettempdir\(')
JS = [(re.compile(r'\b(os\.)?tmpdir\(\)'), 'os.tmpdir() is the system temp dir')]
SH_MKTEMP = re.compile(r'\bmktemp\b(?![^\n]*(\s-p\s|--tmpdir=|\s"?\$\{?\w+\}?/))')


def kind(path, first):
    if path.endswith('.go'):
        return 'go'
    if path.endswith(('.c', '.h')):
        return 'c'
    if path.endswith(('.js', '.mjs')):
        return 'js'
    if path.endswith('.py') or first.startswith('#!') and 'python' in first:
        return 'py'
    if path.endswith('.sh') or first.startswith('#!') and re.search(r'\b(ba|da)?sh\b', first):
        return 'sh'
    return None


def main():
    files = subprocess.check_output(['git', 'ls-files'], text=True).splitlines()
    violations = []
    for path in files:
        if SKIP.search(path):
            continue
        try:
            with open(path, encoding='utf-8') as f:
                text = f.read()
        except (UnicodeDecodeError, FileNotFoundError, IsADirectoryError):
            continue
        language = kind(path, text.split('\n', 1)[0])
        if language is None:
            continue
        test = bool(TEST.search(path))
        for number, line in enumerate(text.splitlines(), 1):
            found = []
            if LITERAL_TMP.search(line):
                found.append('literal /tmp path')
            if language == 'go' and not test:
                found += [why for rule, why in GO if rule.search(line)]
            elif language == 'c' and not test:
                found += [why for rule, why in C if rule.search(line)]
            elif language == 'js' and not test:
                found += [why for rule, why in JS if rule.search(line)]
            elif language == 'py' and not test:
                m = PY_TEMP.search(line)
                if m and 'dir=' not in m.group(2):
                    found.append('tempfile without an explicit dir= uses the system temp dir')
                if PY_GETTEMP.search(line):
                    found.append('tempfile.gettempdir() is the system temp dir')
            elif language == 'sh' and SH_MKTEMP.search(line):
                found.append('mktemp without an explicit directory uses the system temp dir')
            violations += [f'{path}:{number}: {why}: {line.strip()}' for why in found]
    if violations:
        print('\n'.join(violations), file=sys.stderr)
        print(f'\n{len(violations)} forbidden temporary-file use(s).\n\n'
              'This change must not be submitted as a pull request.\n\n' + WHY, file=sys.stderr)
        return 1
    print('no /tmp or system temp-dir usage found')
    return 0


if __name__ == '__main__':
    sys.exit(main())
