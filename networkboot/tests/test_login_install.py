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
            (root / 'etc/gdm3').mkdir()
            (root / 'etc/gdm3/custom.conf').write_text('[daemon]\nInitialSetupEnable=true\n\n[security]\n')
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
            self.assertEqual(config, {'uri': 'http://192.0.2.1:7419', 'sudo': True})
            self.assertEqual((root / 'etc/security/stqr-home.json').stat().st_mode & 0o777, 0o600)
            self.assertFalse((root / 'etc/sudoers.d/90-stqr-uid-123').exists())
            self.assertEqual((root / 'etc/gdm3/custom.conf').read_text(),
                             '[daemon]\nInitialSetupEnable=false\n\n[security]\n')

            installer.install(root, dict(plan, encrypted=True), '192.0.2.1')
            for path in ('etc/security/stqr-home.json', 'usr/lib/stqr-networkboot/home-template.json'):
                self.assertIs(json.loads((root / path).read_text())['encrypted'], True)
            with self.assertRaises(ValueError):
                installer.install(root, dict(plan, encrypted="true"))

    def test_rejects_old_enumerated_plan(self):
        with tempfile.TemporaryDirectory() as temporary:
            with self.assertRaisesRegex(ValueError, 'credential-free'):
                installer.install(temporary, {'schema': 1, 'uri': 'http://127.0.0.1:7419', 'accounts': []})

    def test_retire_prepared_accounts_without_touching_local_user_or_home(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / 'etc/pam.d').mkdir(parents=True)
            (root / 'etc/security').mkdir()
            (root / 'etc/pam.d/common-auth').write_text('auth required pam_unix.so\n')
            (root / 'etc/pam.d/common-session').write_text('session optional pam_systemd.so\n')
            uid = 0x52345678
            stale_uid = 0x62345678
            data = {
                'passwd': f'root:x:0:0::/root:/bin/bash\nlocal:x:1000:1000::/home/local:/bin/bash\nalice:x:{uid}:{uid}:alice:/home/alice:/bin/bash\nstale:x:{stale_uid}:{stale_uid}:stale:/home/stale:/bin/bash\n',
                'group': f'root:x:0:\nlocal:x:1000:\nalice:x:{uid}:\nstale:x:{stale_uid}:\nstqr-login:x:60000:alice,stale\n',
                'shadow': 'root:!:0::::::\nlocal:hash:0::::::\nalice:oldhash:0::::::\nstale:!:0::::::\n',
                'gshadow': 'root:!::\nlocal:!::\nalice:!::\nstale:!::\nstqr-login:!::alice,stale\n',
            }
            for name, value in data.items():
                (root / 'etc' / name).write_text(value)
            old = {'schema': 1, 'accounts': [{'name': 'alice', 'id': '12345678' + '00'*12, 'uid': uid, 'bucket': 'ab'*16}]}
            (root / 'etc/security/stqr-login.json').write_text(json.dumps(old))
            home = root / 'home/alice'
            home.mkdir(parents=True)
            (home / 'keep').write_text('old data')
            installer.install(root, {'schema': 2, 'uri': 'http://127.0.0.1:7419'})
            self.assertNotIn('alice:', (root / 'etc/passwd').read_text())
            self.assertNotIn('stale:', (root / 'etc/passwd').read_text())
            self.assertNotIn('alice:', (root / 'etc/shadow').read_text())
            self.assertIn('local:x:1000:1000:', (root / 'etc/passwd').read_text())
            self.assertNotIn(':alice', (root / 'etc/group').read_text())
            self.assertEqual((home / 'keep').read_text(), 'old data')
            self.assertFalse((root / 'etc/security/stqr-login.json').exists())
            self.assertFalse((root / 'var/lib/stqr-login/legacy-pending').exists())

if __name__ == '__main__':
    unittest.main()
