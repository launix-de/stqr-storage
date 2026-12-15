# SPDX-License-Identifier: GPL-3.0-only
from pathlib import Path
import json
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).parent))
import apt_cow
import apt_guest as guest


class AptFixture(unittest.TestCase):
    @unittest.skipUnless(shutil.which('dpkg-deb') and shutil.which('dpkg-scanpackages'),
                         'requires dpkg-dev')
    def test_both_pinned_packages_and_manifests(self):
        with tempfile.TemporaryDirectory() as name:
            root = Path(name)
            apt_cow.fixture(root)
            manifest = json.loads((root / 'manifest.json').read_text())
            self.assertNotEqual(manifest['1.0'], manifest['2.0'])
            index = (root / 'repo/Packages').read_text()
            for version in ('1.0', '2.0'):
                package = root / 'repo' / (version + '.deb')
                self.assertIn('Version: ' + version + '\n', index)
                self.assertIn('SHA256: ' + guest.digest(package), index)
                tree = root / version
                subprocess.run(['dpkg-deb', '-x', package, tree], check=True)
                payload = tree / guest.DATA.relative_to('/')
                service = tree / guest.UNIT.relative_to('/')
                self.assertEqual((payload / 'current').readlink(), Path('revision-' + version))
                self.assertEqual(guest.digest(payload / 'current'), manifest[version]['hash'])
                self.assertEqual(guest.digest(service), manifest[version]['unit'])

    def test_dirty_database_and_sibling_leaks(self):
        with patch.object(guest, 'run', return_value='install ok installed 2.0'):
            with self.assertRaisesRegex(ValueError, 'sibling-version'):
                guest.check('sibling', {})
        with patch.object(guest, 'run', side_effect=['', 'unfinished package']):
            with self.assertRaisesRegex(ValueError, 'audit-lines'):
                guest.check('upgrade', {})
        with patch.object(guest, 'run', return_value=''), patch.object(Path, 'iterdir', return_value=[]), \
                patch.object(guest.os.path, 'lexists', return_value=True):
            with self.assertRaisesRegex(ValueError, 'sibling-stqr-apt-fixture'):
                guest.check('sibling', {})

    def test_guest_output_is_filtered_and_unique(self):
        raw = b'login: STQR_APT upgrade PASS\r\n'
        self.assertEqual(apt_cow.verdict(raw, 'upgrade'), 'STQR_APT upgrade PASS')
        for bad in (raw * 2, b'STQR_APT sibling PASS', b'APT_STEP index\nprivate boot log'):
            with self.assertRaises(RuntimeError) as err:
                apt_cow.verdict(bad, 'upgrade')
            self.assertNotIn('private boot log', str(err.exception))
