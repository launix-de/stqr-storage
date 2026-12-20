# SPDX-License-Identifier: GPL-3.0-only
"""One temporary identity and private kstqr upper per boot.

The claim connection is owned by the mounted kernel superblock, not a userspace
helper. EOF triggers revocation and collection. Uncollected sessions retain a
private recovery marker; restarting a gateway never guesses that they are idle.
"""
from concurrent.futures import Future
import json
import os
import subprocess
from pathlib import Path
import re
import secrets
import socket
import threading
import time
import urllib.parse
from common import ctl

class NativeSessions:
    def __init__(self, config, runtime, upper_gib, max_sessions=64, server=None, edit=False, reuse=False, clone=False, image_name=None, secret_file=None):
        self.config, self.runtime = config, Path(runtime)
        self.server = server
        self.mode = 'edit' if edit else 'reuse' if reuse else 'clone' if clone else 'overlay'
        self.image_name = image_name
        self.secret_file = secret_file
        self.create_command = 'edit-session-create' if edit else 'reuse-session-create' if reuse else 'clone-session-create' if clone else 'boot-session-create'
        self.quota, self.maximum = upper_gib << 30, max_sessions
        self.runtime.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.lock = threading.Lock()
        self.cleanup_done = threading.Condition(self.lock)
        self.items = {}
        self.tokens = {}
        self.provisioning = {}  # MAC -> marker; counted and excluded from recovery.
        self.collecting = set()
        self.retries = {}  # marker -> (next attempt, delay, last outcome)
        self.closed = threading.Event()
        self.reaper = threading.Thread(target=self._expire, daemon=True)
        self.reaper.start()

    def allocate(self, mac, ip, lower, release=None, *, poll=False):
        with self.lock:
            if self.closed.is_set():
                raise RuntimeError('gateway is stopping')
            old = self.items.get(mac)
            if old:
                if old['ip'] != ip or old['claimed'] or old.get('cleaning'):
                    raise RuntimeError('this MAC already has an active boot session')
                return old['token']
            if mac in self.provisioning:
                if poll:
                    return None
                raise RuntimeError('this MAC already has a boot session being provisioned')
            if len(self.items) + len(self.provisioning) >= self.maximum:
                raise RuntimeError('maximum concurrent boot sessions reached')
            marker = self.runtime / ('boot-' + secrets.token_hex(16) + '.json')
            self.provisioning[mac] = marker
        if not poll:
            return self._provision(mac, ip, lower, release, marker)

        # iPXE may close the HTTP request before an ALL round completes.
        # Keep exactly one provisioner and let the next poll claim its result.
        result = Future()
        def run():
            try:
                result.set_result(self._provision(mac, ip, lower, release, marker))
            except Exception as error:
                result.set_exception(error)
                if not isinstance(error, subprocess.CalledProcessError) or error.returncode != os.EX_TEMPFAIL:
                    print(f'Boot provisioning failed: {type(error).__name__}', flush=True)
        try:
            threading.Thread(target=run, daemon=True).start()
        except RuntimeError:
            with self.lock:
                self.provisioning.pop(mac, None)
            raise
        try:
            return result.result(timeout=1)
        except TimeoutError:
            return None

    def _provision(self, mac, ip, lower, release, marker):
        try:
            options = ['--size', str(self.quota), '--session-record', str(marker)]
            if self.image_name:
                options += ['--image-name', self.image_name]
            if self.mode == 'reuse':
                options += ['--mac', mac, '--secret-file', str(self.secret_file)]
            data = json.loads(ctl(self.config, *options, self.create_command, lower, capture=True))
            for field in ('user', 'upper', 'lower'):
                # Go ID is JSON encoded as an array of sixteen bytes.
                value = data[field]
                if isinstance(value, list) and len(value) == 16:
                    data[field] = bytes(value).hex()
                if not re.fullmatch('[0-9a-f]{32}', data[field]):
                    raise RuntimeError('invalid boot session ID')
            data.setdefault('mode', 'overlay')
            if data['mode'] != self.mode or (data['upper'] == data['lower']) != (self.mode == 'edit'):
                raise RuntimeError('session mode does not match bucket identities')
            if any(not isinstance(data[k], str) or '\n' in data[k] or '\r' in data[k]
                   for k in ('uri', 'username', 'password')):
                raise RuntimeError('invalid boot credentials')
            endpoint = urllib.parse.urlsplit(data['uri'])
            if self.server and endpoint.hostname in ('localhost', '127.0.0.1', '::1'):
                data['uri'] = urllib.parse.urlunsplit((endpoint.scheme,
                    f'{self.server}:{endpoint.port or 80}', endpoint.path, '', ''))
            try:
                recorded = json.loads(marker.read_text())
                if any(recorded.get(k) != data[k] for k in ('user', 'upper', 'lower')) or recorded.get('mode', 'overlay') != self.mode:
                    raise RuntimeError('boot session recovery record differs from provisioned identity')
            except BaseException:
                self._collect(marker, data, force=True)
                raise
            data.update(ip=ip, mac=mac, claimed=False, socket=None, marker=marker,
                        created=time.monotonic(), token=secrets.token_hex(32), release=release)
            with self.lock:
                if not self.closed.is_set():
                    self.items[mac] = data
                    self.tokens[data['token']] = data
                    return data['token']
            # Stop raced with provisioning. Do not publish credentials after stop;
            # collect safely or retain its private recovery marker.
            self._collect(marker, data, force=True)
            raise RuntimeError('gateway is stopping')
        finally:
            with self.lock:
                self.provisioning.pop(mac, None)

    def boot_version(self, token):
        with self.lock:
            item = self.tokens.get(token)
            if not item or item.get('cleaning'):
                raise RuntimeError('boot session expired')
            return item['release']

    def claim(self, token, ip, connection):
        with self.lock:
            item = self.tokens.get(token)
            if not item or item['ip'] != ip or item['claimed'] or item.get('cleaning') or self.closed.is_set():
                raise RuntimeError('invalid or already claimed boot session')
            item['claimed'], item['socket'] = True, connection
            # A clone's source remains in the private recovery record. The
            # guest mounts only its own writable COW bucket as a plain root.
            claim = dict(item)
            if claim['mode'] == 'clone':
                claim['lower'] = claim['upper']
                claim['mode'] = 'edit'
            elif claim['mode'] == 'reuse':
                claim['mode'] = 'overlay'
            payload = 'STQR-BOOT-1\n' + ''.join(f'{k}={claim[k]}\n' for k in
                         ('uri', 'username', 'password', 'lower', 'upper', 'mode')) + '\n'
            return item, payload.encode()

    def release(self, item, only_unclaimed=False):
        with self.lock:
            if only_unclaimed and item['claimed']:
                return
            if item.get('cleaning'):
                return
            item['cleaning'] = True
        try:
            # Claim EOF is a new lifecycle event: bypass an old recovery backoff.
            self._collect(item['marker'], item, force=True)
        finally:
            with self.cleanup_done:
                if self.items.get(item['mac']) is item:
                    del self.items[item['mac']]
                self.tokens.pop(item['token'], None)
                self.cleanup_done.notify_all()
            item['password'] = ''

    def _collect(self, marker, record, force=False):
        """One bounded cleanup attempt, with backoff only after a proven deferral.

        Exit 75 means local session provisioning or cleanup is still active. It is
        expected, not permission to revoke/delete. Other failures retain records too and are
        reported on transitions. The helper's stderr contains no busy-loop noise.
        """
        with self.lock:
            previous = self.retries.get(marker)
            if marker in self.collecting or (not force and previous and time.monotonic() < previous[0]):
                return
            self.collecting.add(marker)
        outcome = None
        try:
            mode = record.get('mode', 'overlay')
            if mode != 'reuse':
                command = 'edit-session-delete' if mode == 'edit' else 'clone-session-delete' if mode == 'clone' else 'boot-session-delete'
                ctl(self.config, '--session-record', str(marker), command, record['user'], record['upper'], record['lower'], timeout=15)
            marker.unlink(missing_ok=True)
        except subprocess.CalledProcessError as error:
            outcome = 'active' if error.returncode == 75 else 'failed'
        except (OSError, ValueError, RuntimeError, subprocess.SubprocessError):
            outcome = 'failed'
        finally:
            with self.lock:
                self.collecting.discard(marker)
                if outcome is None:
                    self.retries.pop(marker, None)
                else:
                    delay = min(60, previous[1] * 2) if previous and not force else 1
                    self.retries[marker] = (time.monotonic() + delay, delay, outcome)
            if outcome and (not previous or previous[2] != outcome):
                detail = 'session operation still active' if outcome == 'active' else 'cleanup failed'
                print(f"Boot session retained ({detail}): {marker}", flush=True)

    def recover(self):
        """Collect only our private recovery records, never bucket name patterns.

        The gateway owns session shutdown before revocation. A gateway restart
        does not provide a server-side bucket lease; the recovery record remains
        until the client-side cleanup completes. Busy sessions retain markers.
        """
        with self.lock:
            current = {item['marker'] for item in self.items.values()} | set(self.provisioning.values())
            # Capture names while allocation is excluded. A newly written
            # marker must not be mistaken for a leftover before provisioning
            # has completed and the session has entered the live registry.
            markers = set(self.runtime.glob('boot-*.json'))
            # Removed records must not accumulate retry state indefinitely.
            for marker in self.retries.keys() - markers:
                self.retries.pop(marker, None)
            now = time.monotonic()
            candidates = [p for p in markers if p not in current and
                          (p not in self.retries or self.retries[p][0] <= now)]
        for marker in candidates:
            if self.closed.is_set():
                return
            if marker in current:
                continue
            try:
                st = marker.lstat()
                if marker.is_symlink() or st.st_uid != os.geteuid() or st.st_mode & 0o077:
                    continue
                record = json.loads(marker.read_text())
                if not isinstance(record, dict):
                    continue
                if any(not isinstance(record.get(k), str) or not re.fullmatch('[0-9a-f]{32}', record[k]) for k in ('user', 'upper', 'lower')):
                    continue
                mode = record.get('mode', 'overlay')
                if mode not in ('overlay', 'edit', 'reuse', 'clone') or (record['upper'] == record['lower']) != (mode == 'edit'):
                    continue
                self._collect(marker, record)
            except (OSError, ValueError, RuntimeError, subprocess.SubprocessError):
                # A live client, unavailable member or uncertain admin result
                # keeps the record for a later retry. Never force disconnection.
                continue

    def _expire(self):
        while not self.closed.wait(1):
            self.recover()
            with self.lock:
                stale = [i for i in self.items.values()
                         if not i['claimed'] and time.monotonic()-i['created'] >= 3600]
            for item in stale:
                self.release(item, only_unclaimed=True)

    def close(self):
        # Publish stop under the same lock as the final allocation handoff.
        # A provisioner returning later rolls back instead of issuing a token.
        with self.lock:
            self.closed.set()
        self.reaper.join()
        with self.lock:
            items = list(self.items.values())
        for item in items:
            if item['socket']:
                try:
                    item['socket'].shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
            self.release(item)
        # A claim handler may already be in release(). Its cleanup helper must
        # finish before the gateway process exits, or its recovery marker can
        # survive even though the helper would have succeeded.
        with self.cleanup_done:
            self.cleanup_done.wait_for(lambda: all(self.items.get(item['mac']) is not item for item in items))
