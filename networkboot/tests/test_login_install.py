# SPDX-License-Identifier: GPL-3.0-only
import importlib.machinery
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
loader = importlib.machinery.SourceFileLoader('login_install', str(ROOT / 'pam/install-login'))
spec = importlib.util.spec_from_loader(loader.name, loader)
installer = importlib.util.module_from_spec(spec)
loader.exec_module(installer)

class LoginInstall(unittest.TestCase):
    def test_guest_login_has_no_enumeration_or_admin_credentials(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / 'etc/pam.d').mkdir(parents=True)
            (root / 'etc/pam.d/common-auth').write_text('auth required pam_unix.so\n')
            (root / 'etc/pam.d/common-session').write_text('session optional pam_systemd.so\n')
            (root / 'etc/sudoers.d').mkdir()
            (root / 'etc/sudoers.d/90-stqr-uid-123').write_text('# STQR guest: this authenticated login session only.\n"user" ALL=(ALL:ALL) PASSWD: ALL\n')
            plan = {'schema': 2, 'uri': 'http://127.0.0.1:7419'}
            installer.install(root, plan, '192.0.2.1')
            installer.install(root, plan, '192.0.2.1')
            self.assertFalse((root / 'etc/passwd').exists())
            self.assertFalse((root / 'etc/shadow').exists())
            auth = (root / 'etc/pam.d/common-auth').read_text()
            self.assertEqual(auth.count(installer.START), 1)
            self.assertLess(auth.index('pam_stqr.so'), auth.index('pam_unix.so'))
            session = (root / 'etc/pam.d/common-session').read_text()
            self.assertLess(session.index('pam_stqr.so'), session.index('pam_systemd.so'))
            config = json.loads((root / 'etc/security/stqr-home.json').read_text())
            self.assertEqual(config, {'uri': 'http://192.0.2.1:7419'})
            self.assertEqual((root / 'etc/security/stqr-home.json').stat().st_mode & 0o777, 0o600)
            self.assertFalse((root / 'etc/sudoers.d/90-stqr-uid-123').exists())

    def test_rejects_old_enumerated_plan(self):
        with tempfile.TemporaryDirectory() as temporary:
            with self.assertRaisesRegex(ValueError, 'credential-free'):
                installer.install(temporary, {'schema': 1, 'uri': 'http://127.0.0.1:7419', 'accounts': []})

if __name__ == '__main__':
    unittest.main()
