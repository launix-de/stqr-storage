import importlib.machinery
import importlib.util
import json
from pathlib import Path
from types import SimpleNamespace
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
loader = importlib.machinery.SourceFileLoader('stqr_home_identity', str(ROOT / 'pam/stqr-home'))
spec = importlib.util.spec_from_loader(loader.name, loader)
helper = importlib.util.module_from_spec(spec)
loader.exec_module(helper)

class HomeIdentity(unittest.TestCase):
    def test_recent_login_cache_expires_without_changing_identity(self):
        with tempfile.TemporaryDirectory() as temporary:
            base = Path(temporary)
            identities, recent, users = (base / name for name in ('identities', 'identities/recent', 'users'))
            identities.mkdir(mode=0o700)
            identity = identities / 'alice'
            identity.write_text('{"id":"immutable"}')
            original_lstat = Path.lstat
            def lstat(path):
                result = original_lstat(path)
                if path == identities or path == recent or path == recent / 'alice':
                    return SimpleNamespace(st_mode=result.st_mode, st_uid=0, st_gid=result.st_gid)
                return result
            with patch.object(helper, 'IDENTITIES', identities), patch.object(helper, 'RECENT', recent), patch.object(helper, 'ACCOUNTS_SERVICE_USERS', users), patch.object(Path, 'lstat', lstat), patch.object(helper.time, 'time', return_value=1_000_000_000):
                helper.remember_login('alice')
                self.assertEqual((users / 'alice').read_text(), '[User]\nSystemAccount=false\n')
                self.assertEqual(json.loads((recent / 'alice').read_text())['last_login'], 1_000_000_000)
                with patch.object(helper.time, 'time', return_value=1_000_000_000 + helper.RECENT_SECONDS - 1):
                    helper.expire_logins()
                self.assertTrue((recent / 'alice').exists())
                with patch.object(helper.time, 'time', return_value=1_000_000_000 + helper.RECENT_SECONDS + 1):
                    helper.expire_logins()
                self.assertEqual((users / 'alice').read_text(), '[User]\nSystemAccount=true\n')
                self.assertFalse((recent / 'alice').exists())
                self.assertTrue(identity.exists())

    def test_only_authenticated_immutable_identity_is_adopted(self):
        with tempfile.TemporaryDirectory() as temporary:
            base = Path(temporary)
            run, identities, users = (base / name for name in ('run', 'identities', 'users'))
            run.mkdir()
            accounts, groups, commands = {}, {}, []
            uid = 0x52345678
            def get_name(name):
                if name not in accounts: raise KeyError(name)
                return accounts[name]
            def get_uid(number):
                for account in accounts.values():
                    if account.pw_uid == number: return account
                raise KeyError(number)
            def get_group(name):
                if name not in groups: raise KeyError(name)
                return groups[name]
            def get_gid(number):
                for group in groups.values():
                    if group.gr_gid == number: return group
                raise KeyError(number)
            def command(argv, check):
                commands.append(argv[0])
                if argv[0].endswith('groupadd'):
                    groups[argv[-1]] = SimpleNamespace(gr_name=argv[-1], gr_gid=int(argv[2]))
                else:
                    accounts[argv[-1]] = SimpleNamespace(pw_name=argv[-1], pw_uid=int(argv[2]), pw_gid=int(argv[4]), pw_dir=argv[7])
            original_lstat = Path.lstat
            def lstat(path):
                result = original_lstat(path)
                return SimpleNamespace(st_mode=result.st_mode, st_uid=0, st_gid=result.st_gid) if path == identities else result
            with patch.object(helper, 'RUN', run), patch.object(helper, 'IDENTITIES', identities), patch.object(helper, 'ACCOUNTS_SERVICE_USERS', users), patch.object(helper.pwd, 'getpwnam', side_effect=get_name), patch.object(helper.pwd, 'getpwuid', side_effect=get_uid), patch.object(helper.grp, 'getgrnam', side_effect=get_group), patch.object(helper.grp, 'getgrgid', side_effect=get_gid), patch.object(helper.subprocess, 'run', side_effect=command), patch.object(helper, 'trusted', side_effect=lambda path: json.loads(path.read_text())), patch.object(Path, 'lstat', lstat):
                identity = '12345678' + '00' * 12
                account = helper.ensure_account('alice', identity)
                self.assertEqual(account.pw_uid, uid)
                self.assertEqual(commands, ['/usr/sbin/groupadd', '/usr/sbin/useradd'])
                self.assertEqual((users / 'alice').read_text(), '[User]\nSystemAccount=true\n')
                helper.ensure_account('alice', identity)
                self.assertEqual(len(commands), 2)
                with self.assertRaisesRegex(RuntimeError, 'another STQR account'):
                    helper.ensure_account('alice', '12345679' + '00' * 12)
                accounts['local'] = SimpleNamespace(pw_name='local', pw_uid=1000, pw_gid=1000, pw_dir='/home/local')
                with self.assertRaisesRegex(RuntimeError, 'existing Unix account'):
                    helper.ensure_account('local', 'abcdef00' + '00' * 12)

if __name__ == '__main__':
    unittest.main()
