# SPDX-License-Identifier: GPL-3.0-only
"""Positive and negative controls for the tracked-code staging guard."""
import importlib.util
from pathlib import Path
import unittest
import subprocess
import sys
import tempfile
import os
import shutil
import re

SPEC = importlib.util.spec_from_file_location('no_tmp', Path(__file__).with_name('no-tmp.py'))
GUARD = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(GUARD)
SYSTEM_PATH = '/' + 'tmp'


class ScannerTests(unittest.TestCase):
    def rejected(self, path, source):
        result = GUARD.scan_source(path, source)
        self.assertTrue(result, (path, source))
        return result

    def accepted(self, path, source):
        self.assertEqual([], GUARD.scan_source(path, source), (path, source))

    def test_go_multiline_alias_and_legacy_helpers(self):
        cases = ['os.CreateTemp(\n "", "payload")',
                 'import disk "os"\nf, e := disk.MkdirTemp(\n ``, "spill")',
                 'import old "io/ioutil"\nf := old.TempFile("", "spill")',
                 'os.TempDir()', 'import . "os"\nCreateTemp("", "x")']
        for source in cases:
            with self.subTest(source=source):
                self.rejected('server/input.go', source)
        self.accepted('server/config.go', 'os.CreateTemp(filepath.Dir(path), ".replace-*")')
        self.accepted('server/input_test.go', 'os.CreateTemp("", "test")')

    def test_python_aliases_nested_and_multiline(self):
        for source in ['import tempfile as stage\nstage.mkstemp(\n prefix="x")',
                       'from tempfile import NamedTemporaryFile as make\nmake()',
                       'from tempfile import gettempdir as base\nbase()',
                       'tempfile.TemporaryDirectory(\n dir=None)',
                       'tempfile.mkstemp("", "", "")',
                       'tempfile.TemporaryFile(dir="")',
                       'from tempfile import *\nmkstemp()']:
            with self.subTest(source=source):
                self.rejected('networkboot/prepare', '#!/usr/bin/env python3\n' + source)
        self.accepted('networkboot/state.py', 'import tempfile as t\nt.mkstemp(dir=Path(record).parent, prefix=".state-")')
        self.accepted('networkboot/state.py', 'import tempfile\ntempfile.mkstemp("", "", owned)')
        self.accepted('tools/test-deb.py', 'import tempfile\ntempfile.TemporaryDirectory()')
        self.rejected('networkboot/broken.py', 'def broken(')

    def test_rust_including_aliased_import(self):
        for source in ['std::env::temp_dir()', 'tempfile::NamedTempFile::new()',
                       'tempfile::tempdir()', 'tempfile::Builder::new().tempfile()',
                       'use std::env::temp_dir as work;\nwork()',
                       'use tempfile::NamedTempFile as Scratch;\nScratch::new()']:
            with self.subTest(source=source):
                self.rejected('client/rust/src/store.rs', source)
        self.accepted('client/rust/src/store.rs', 'NamedTempFile::new_in(owned)')
        self.accepted('client/rust/tests/store.rs', 'tempfile::tempdir()')

    def test_c_and_javascript(self):
        self.rejected('client/c/src/io.c', 'FILE *f = tmpfile\n();')
        self.rejected('client/c/src/io.c', 'const char *base = P_tmpdir;')
        self.rejected('client/js/store.mjs', 'import { tmpdir as base } from "node:os";\nbase()')
        self.rejected('client/js/store.mjs', 'const {tmpdir: base} = require("os");\nbase()')
        self.rejected('client/js/store.ts', 'os.tmpdir\n()')
        self.accepted('client/js/store.test.mjs', 'os.tmpdir()')

    def test_shell_default_vs_explicit_owned_paths(self):
        for source in ['stage=$(mktemp -d)', 'mktemp \\\n -d', 'mktemp --tmpdir', 'mktemp -p', 'mktemp --tmpdir=""',
                       "mktemp -p ''"]:
            with self.subTest(source=source):
                self.rejected('tools/build.sh', source)
        for source in ['mktemp -d "$out/.stqr-deb.XXXXXXXX"',
                       'mktemp -p "$out" .stage.XXXXXXXX',
                       'mktemp \\\n --tmpdir="$out" .stage.XXXXXXXX']:
            with self.subTest(source=source):
                self.accepted('tools/build.sh', source)

    def test_literal_path_cannot_hide_in_tests_comments_or_old_exclusions(self):
        for path in ['server/example_test.go', 'benchmarks/measure.py', 'docs/example.sh',
                     'tools/ci/no-tmp.py', 'client/rust/tests/fixture.rs']:
            with self.subTest(path=path):
                self.rejected(path, '# fixture ' + SYSTEM_PATH + '/payload')
        self.accepted('networkboot/store.py', 'path = "/var/tmp-owned/data"')
        self.accepted('notes.md', 'documentation may discuss ' + SYSTEM_PATH)

    def test_line_numbers_and_false_negatives_not_empty_rules(self):
        result = self.rejected('server/store.go', '\n\nf := os.CreateTemp(\n "", "x")')
        self.assertEqual(3, result[0][0])
        self.assertNotEqual(GUARD.scan_source('server/s.go', 'os.CreateTemp("", "x")'),
                            GUARD.scan_source('server/s.go', 'os.CreateTemp(owned, "x")'))


    def test_command_scans_tracked_files_and_returns_nonzero(self):
        checker = Path(__file__).with_name('no-tmp.py').resolve()
        with tempfile.TemporaryDirectory(prefix='stqr-guard-test-') as directory:
            root = Path(directory)
            subprocess.run(['git', 'init', '-q', directory], check=True)
            (root / 'scratch.rs').write_text('std::env::temp_dir()')
            (root / 'not-tracked.go').write_text('os.CreateTemp("", "payload")')
            subprocess.run(['git', 'add', 'scratch.rs'], cwd=root, check=True)
            bad = subprocess.run([sys.executable, str(checker)], cwd=root, capture_output=True, text=True)
            self.assertEqual(1, bad.returncode)
            self.assertIn('scratch.rs:1:', bad.stderr)
            self.assertNotIn('not-tracked.go', bad.stderr)
            (root / 'scratch.rs').write_text('std::fs::File::open(owned)')
            good = subprocess.run([sys.executable, str(checker)], cwd=root, capture_output=True, text=True)
            self.assertEqual(0, good.returncode, good.stderr)


class WorkflowAndPackagingTests(unittest.TestCase):
    def test_all_workflows_relocate_temporary_directory(self):
        root = Path(__file__).resolve().parents[2]
        for path in (root / '.github/workflows').glob('*.yml'):
            text = path.read_text()
            self.assertNotRegex(text, r'(?m)^env:\n  TMPDIR:')
            jobs = re.split(r'(?m)^  [a-z][a-z0-9-]*:\n', text.split('jobs:\n', 1)[1])[1:]
            self.assertTrue(jobs, path)
            for job in jobs:
                self.assertIn('TMPDIR: ${{ runner.temp }}', job, path)
                self.assertIn("run: printf 'TMPDIR=%s\\n' \"$TMPDIR\" >> \"$GITHUB_ENV\"", job, path)
                self.assertLess(job.index('Use runner-owned temporary directory'), job.index('setup-go') if 'setup-go' in job else job.index('python3 -m unittest'))
        workflow = (root / '.github/workflows/ci.yml').read_text()
        self.assertIn('  no-tmp:\n', workflow)
        self.assertIn("python3 -m unittest discover -s tools/ci -p 'test_*.py' -v", workflow)
        self.assertIn('python3 tools/ci/no-tmp.py', workflow)

    @unittest.skipUnless(os.name == 'posix' and shutil.which('dpkg-deb') and shutil.which('dpkg-architecture'), 'Debian packaging tools required')
    def test_packaging_cleans_owned_stage_on_build_failure_and_success(self):
        root = Path(__file__).resolve().parents[2]
        with tempfile.TemporaryDirectory(prefix='stqr-package-guard-') as directory:
            work = Path(directory)
            output = work / 'packages with spaces'
            fake = work / 'go'
            goroot = work / 'goroot'
            goroot.mkdir()
            (goroot / 'LICENSE').write_text('test runtime license')
            fake.write_text('#!/bin/sh\nexit 42\n')
            fake.chmod(0o755)
            env = dict(os.environ, GO=str(fake), DEB_ARCH='amd64', FAKE_GOROOT=str(goroot))
            failed = subprocess.run(['sh', str(root / 'tools/build-deb.sh'), '0.0.0-test', str(output)], env=env, capture_output=True, text=True)
            self.assertEqual(42, failed.returncode, failed.stderr)
            self.assertEqual([], list(output.glob('.stqr-deb.*')))
            # Keep this staging test independent of Rust downloads. The package
            # job builds and runs the actual backup binary.
            cargo = work / 'cargo'
            cargo.write_text("""#!/bin/sh
echo '{"reason":"compiler-artifact","package_id":"path+fixture","target":{"name":"stqr-backup"},"executable":"/usr/bin/true"}'
""")
            cargo.chmod(0o755)
            env['CARGO'] = str(cargo)
            fake.write_text("""#!/bin/sh
case "$1" in
  env) printf '%s\\n' "$FAKE_GOROOT" ;;
  list) exit 0 ;;
  build)
    while [ "$#" -gt 0 ]; do
      if [ "$1" = -o ]; then shift; printf 'test executable\\n' > "$1"; chmod 755 "$1"; break; fi
      shift
    done ;;
  *) exit 99 ;;
esac
""")
            built = subprocess.run(['sh', str(root / 'tools/build-deb.sh'), '0.0.0-test', str(output)], env=env, capture_output=True, text=True)
            self.assertEqual(0, built.returncode, built.stderr)
            self.assertEqual([], list(output.glob('.stqr-deb.*')))
            archives = list(output.glob('*.deb'))
            self.assertEqual(1, len(archives))
            contents = subprocess.check_output(['dpkg-deb', '--contents', str(archives[0])], text=True)
            self.assertIn('./usr/bin/stqr', contents)
            self.assertIn('./usr/bin/stqr-backup', contents)

    def test_packaging_stages_inside_owned_output_directory(self):
        root = Path(__file__).resolve().parents[2]
        script = (root / 'tools/build-deb.sh').read_text()
        self.assertIn('stage=$(mktemp -d "$out/.stqr-deb.XXXXXXXX")', script)
        self.assertIn('trap \'rm -rf "$stage"\' EXIT HUP INT TERM', script)
        self.assertEqual([], GUARD.scan_source('tools/build-deb.sh', script))


if __name__ == '__main__':
    unittest.main()
