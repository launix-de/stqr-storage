import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import common


class PXELoginPayload(unittest.TestCase):
    def test_guest_upload_contains_only_user_login_endpoint_and_helpers(self):
        with tempfile.TemporaryDirectory() as temporary:
            work = Path(temporary)
            binaries = work / 'bin'
            binaries.mkdir()
            (binaries / 'pam_stqr.so').write_bytes(b'PAM')
            config = work / 'admin-secret.json'
            config.write_text('{"username":"admin","password":"root-secret"}')
            commands = []

            def prepare(source, command, plan):
                self.assertEqual((source, command), (config, 'prepare-logins'))
                Path(plan).write_text(json.dumps({'schema': 2, 'uri': 'http://192.0.2.1:7419'}))

            with patch.object(common, 'BIN', binaries), patch.object(common, 'ctl', side_effect=prepare), patch.object(common, 'guest_many', side_effect=lambda socket, items: commands.extend(items)):
                common.install_logins(None, work, config)

            plan = json.loads((work / 'login.json').read_text())
            self.assertEqual(plan, {'schema': 2, 'uri': 'http://192.0.2.1:7419'})
            uploads = {item[2]: Path(item[1]) for item in commands if item[0] == 'upload'}
            self.assertEqual(uploads['/usr/lib/stqr-networkboot/login.json'], work / 'login.json')
            self.assertEqual(uploads['/usr/libexec/stqr-bootctl'], binaries / 'stqr-bootctl')
            self.assertEqual(uploads['/usr/libexec/stqr-home'], common.HERE / 'pam/stqr-home')
            self.assertNotIn(config, uploads.values())
            self.assertNotIn('root-secret', (work / 'login.json').read_text())


if __name__ == '__main__':
    unittest.main()
