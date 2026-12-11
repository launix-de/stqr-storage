import importlib.machinery
import importlib.util
import json
from pathlib import Path
import stat
import sys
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
    def test_unprivileged_pxe_close_is_a_noop(self):
        with patch.object(sys, 'argv', ['stqr-home', 'close', 'alice', '0' * 32]), \
             patch.object(helper.os, 'geteuid', return_value=1000), \
             patch.object(helper, 'pxe_boot', return_value=True):
            self.assertIsNone(helper.main())
        with patch.object(sys, 'argv', ['stqr-home', 'close', 'alice', '0' * 32]), \
             patch.object(helper.os, 'geteuid', return_value=1000), \
             patch.object(helper, 'pxe_boot', return_value=False):
            with self.assertRaises(SystemExit):
                helper.main()

    def test_empty_home_mountpoint_is_the_login_cache(self):
        with tempfile.TemporaryDirectory() as temporary:
            base = Path(temporary)
            identities, homes, users = (base / name for name in ('identities', 'home', 'users'))
            identities.mkdir(mode=0o700)
            homes.mkdir()
            identity = identities / 'alice'
            identity.write_text('{"id":"immutable","uid":1234}')
            identity.chmod(0o600)
            legacy = identities / 'recent'
            legacy.mkdir(mode=0o700)
            old_record = legacy / 'alice'
            old_record.write_text('{"last_login":9999999999}')
            old_record.chmod(0o600)
            home = homes / 'alice'
            home.mkdir(mode=0o000)
            home.chmod(0o000)
            start = 1_000_000_000
            import os
            os.utime(home, (start, start))
            original_lstat = Path.lstat
            original_iterdir = Path.iterdir
            def lstat(path):
                result = original_lstat(path)
                if path in (identities, identity, home, legacy, old_record):
                    return SimpleNamespace(st_mode=result.st_mode, st_uid=0, st_gid=result.st_gid, st_mtime=result.st_mtime)
                return result
            def iterdir(path):
                return iter(()) if path == home else original_iterdir(path)
            account = SimpleNamespace(pw_uid=1234, pw_dir=str(home))
            notifications = []
            with patch.object(helper, 'IDENTITIES', identities), patch.object(helper, 'HOMES', homes), patch.object(helper, 'ACCOUNTS_SERVICE_USERS', users), patch.object(helper.pwd, 'getpwnam', return_value=account), patch.object(helper, 'mounted', return_value=False), patch.object(Path, 'lstat', lstat), patch.object(Path, 'iterdir', iterdir), patch.object(helper, 'notify_accountsservice', side_effect=lambda name, visible: notifications.append((name, visible))), patch.object(helper, 'ensure_login_shadow') as unlock:
                with patch.object(helper.time, 'time', return_value=start + helper.LOGIN_CACHE_SECONDS - 1):
                    helper.expire_logins()
                self.assertEqual((users / 'alice').read_text(), '[User]\nSystemAccount=false\n')
                self.assertFalse(legacy.exists())
                with patch.object(helper.time, 'time', return_value=start + helper.LOGIN_CACHE_SECONDS + 1):
                    helper.expire_logins()
                self.assertEqual((users / 'alice').read_text(), '[User]\nSystemAccount=true\n')
                self.assertTrue(identity.exists())
                self.assertEqual(notifications, [('alice', True), ('alice', False)])
                unlock.assert_called_once_with('alice')

    def test_account_listing_preserves_other_accountsservice_settings(self):
        with tempfile.TemporaryDirectory() as temporary:
            users = Path(temporary)
            account = users / 'alice'
            account.write_text('[User]\nLanguage=de_DE\nSystemAccount=true\n[InputSource0]\nxkb=de\n')
            notifications = []
            with patch.object(helper, 'ACCOUNTS_SERVICE_USERS', users), patch.object(helper, 'notify_accountsservice', side_effect=lambda name, visible: notifications.append((name, visible))):
                helper.account_listing('alice', True)
                self.assertEqual(account.read_text(), '[User]\nLanguage=de_DE\nSystemAccount=false\n[InputSource0]\nxkb=de\n')
            self.assertEqual(notifications, [('alice', True)])

    def test_accountsservice_is_notified_for_cache_changes(self):
        with patch.object(helper.subprocess, 'run', return_value=SimpleNamespace(returncode=0)) as run:
            helper.notify_accountsservice('alice', True)
            self.assertEqual(run.call_args.args[0][-3:], ['CacheUser', 's', 'alice'])
            helper.notify_accountsservice('alice', False)
            self.assertEqual(run.call_args.args[0][-3:], ['UncacheUser', 's', 'alice'])

    def test_only_authenticated_immutable_identity_is_adopted(self):
        with tempfile.TemporaryDirectory() as temporary:
            base = Path(temporary)
            run, identities, users = (base / name for name in ('run', 'identities', 'users'))
            sudo_grants = identities / '.sudo-grants'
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
            groups['sudo'] = SimpleNamespace(gr_name='sudo', gr_gid=27, gr_mem=[])
            def append(path, name, entry):
                commands.append(path.name)
                if path == helper.GROUP:
                    groups[name] = SimpleNamespace(gr_name=name, gr_gid=int(entry.split(':')[2]))
                elif path == helper.PASSWD:
                    fields = entry.split(':')
                    accounts[name] = SimpleNamespace(pw_name=name, pw_uid=int(fields[2]), pw_gid=int(fields[3]), pw_dir=fields[5])
            def member(path, group, name, add):
                commands.append(path.name)
                if path == helper.GROUP:
                    if add: groups[group].gr_mem.append(name)
                    else: groups[group].gr_mem.remove(name)
            original_lstat = Path.lstat
            def lstat(path):
                result = original_lstat(path)
                return SimpleNamespace(st_mode=result.st_mode, st_uid=0, st_gid=result.st_gid) if path in (identities, sudo_grants) else result
            with patch.object(helper, 'RUN', run), patch.object(helper, 'IDENTITIES', identities), patch.object(helper, 'SUDO_GRANTS', sudo_grants), patch.object(helper, 'ACCOUNTS_SERVICE_USERS', users), patch.object(helper.pwd, 'getpwnam', side_effect=get_name), patch.object(helper.pwd, 'getpwuid', side_effect=get_uid), patch.object(helper.grp, 'getgrnam', side_effect=get_group), patch.object(helper.grp, 'getgrgid', side_effect=get_gid), patch.object(helper, 'append_account', side_effect=append), patch.object(helper, 'change_group_member', side_effect=member), patch.object(helper, 'notify_accountsservice'), patch.object(helper, 'ensure_login_shadow'), patch.object(helper, 'trusted', side_effect=lambda path: json.loads(path.read_text())), patch.object(Path, 'lstat', lstat):
                identity = '12345678' + '00' * 12
                account = helper.ensure_account('alice', identity)
                self.assertEqual(account.pw_uid, uid)
                self.assertEqual(commands, ['group', 'gshadow', 'passwd', 'shadow'])
                self.assertEqual((users / 'alice').read_text(), '[User]\nSystemAccount=true\n')
                helper.ensure_account('alice', identity)
                self.assertEqual(len(commands), 6)
                helper.ensure_account('alice', identity, sudo=True)
                self.assertEqual(commands[-2:], ['group', 'gshadow'])
                helper.ensure_account('alice', identity, sudo=True)
                self.assertIn('alice', groups['sudo'].gr_mem)
                helper.ensure_account('alice', identity, sudo=False)
                self.assertEqual(commands[-2:], ['group', 'gshadow'])
                self.assertFalse((sudo_grants / 'alice').exists())
                groups['sudo'].gr_mem.append('alice')
                helper.ensure_account('alice', identity, sudo=False)
                self.assertIn('alice', groups['sudo'].gr_mem)
                with self.assertRaisesRegex(RuntimeError, 'another STQR account'):
                    helper.ensure_account('alice', '12345679' + '00' * 12)
                accounts['local'] = SimpleNamespace(pw_name='local', pw_uid=1000, pw_gid=1000, pw_dir='/home/local')
                with self.assertRaisesRegex(RuntimeError, 'existing Unix account'):
                    helper.ensure_account('local', 'abcdef00' + '00' * 12)

    def test_sudo_policy_boolean_allow_and_deny(self):
        self.assertTrue(helper.sudo_allowed(True, 'alice'))
        self.assertFalse(helper.sudo_allowed(False, 'alice'))
        self.assertTrue(helper.sudo_allowed({'allow': ['alice']}, 'alice'))
        self.assertFalse(helper.sudo_allowed({'allow': ['alice']}, 'bob'))
        self.assertTrue(helper.sudo_allowed({'deny': ['bob']}, 'alice'))
        self.assertFalse(helper.sudo_allowed({'deny': ['bob']}, 'bob'))
        self.assertFalse(helper.sudo_allowed({'allow': ['alice'], 'deny': ['alice']}, 'alice'))
        for invalid in ('true', {}, {'allow': 'alice'}, {'deny': ['../alice']}, {'all': True}):
            with self.assertRaises(ValueError):
                helper.sudo_allowed(invalid, 'alice')

    def test_existing_unmanaged_unix_name_is_left_to_local_pam(self):
        with tempfile.TemporaryDirectory() as temporary:
            identities = Path(temporary)
            def lookup(name):
                if name != 'local':
                    raise KeyError(name)
                return SimpleNamespace(pw_name=name)
            with patch.object(helper, 'IDENTITIES', identities), patch.object(helper.pwd, 'getpwnam', side_effect=lookup):
                self.assertTrue(helper.unmanaged_local_account('local'))
                self.assertFalse(helper.unmanaged_local_account('new'))
                (identities / 'local').write_text('{}')
                self.assertFalse(helper.unmanaged_local_account('local'))

    def test_existing_home_metadata_does_not_repeat_remote_writes(self):
        home = SimpleNamespace(stat=lambda: SimpleNamespace(st_uid=42, st_gid=43, st_mode=stat.S_IFDIR | 0o700))
        with patch.object(helper.os, 'chown') as chown, patch.object(helper.os, 'chmod') as chmod:
            helper.ensure_home_metadata(home, 42, 43)
            chown.assert_not_called()
            chmod.assert_not_called()

    def test_locked_shadow_gets_unknown_password_and_unlocked_entry_is_unchanged(self):
        with tempfile.TemporaryDirectory() as temporary:
            shadow = Path(temporary) / 'shadow'
            shadow.write_text('alice:!:19000:0:99999:7:::\n')
            shadow.chmod(0o600)
            original_lstat = Path.lstat
            def lstat(path):
                result = original_lstat(path)
                if path == shadow:
                    return SimpleNamespace(st_mode=result.st_mode, st_uid=0, st_nlink=1)
                return result
            with patch.object(helper, 'SHADOW', shadow), patch.object(helper.secrets, 'token_urlsafe', return_value='unknown-secret'), patch.object(helper.subprocess, 'run') as run, patch.object(Path, 'lstat', lstat):
                run.return_value = SimpleNamespace(stdout='$6$salt$hash\n')
                helper.ensure_login_shadow('alice')
                self.assertEqual(run.call_args_list[0].args[0], ['/usr/bin/openssl', 'passwd', '-6', '-stdin'])
                self.assertIn('alice:$6$salt$hash:', shadow.read_text())
                shadow.write_text('alice:$6$salt$hash:19000:0:99999:7:::\n')
                run.reset_mock()
                helper.ensure_login_shadow('alice')
                run.assert_not_called()

if __name__ == '__main__':
    unittest.main()
