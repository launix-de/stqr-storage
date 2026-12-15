import importlib.util
from pathlib import Path
import subprocess
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location("firefox_guest", Path(__file__).with_name("firefox_guest.py"))
guest = importlib.util.module_from_spec(spec)
spec.loader.exec_module(guest)


class FirefoxGuestTest(unittest.TestCase):
    @patch.object(subprocess, "check_output")
    def test_exact_bucket(self, output):
        output.return_value = f"kstqr rw,readonly_bucket={'a'*32},bucket={'b'*32}\n"
        self.assertEqual(guest.mount_bucket("/"), "b"*32)
        for value in (f"ext4 rw,bucket={'a'*32}", f"kstqr rw,readonly_bucket={'a'*32}"):
            output.return_value = value
            with self.assertRaises(RuntimeError):
                guest.mount_bucket("/")

    @patch.object(subprocess, "run")
    def test_journal_visibility(self, run):
        log = run.return_value
        log.returncode, log.stdout, log.stderr = 0, "started", ""
        self.assertEqual(guest.diagnostics([], "panic"), [])
        log.stdout = "started\nPANIC cannot checkpoint"
        self.assertEqual(guest.diagnostics([], "panic"), ["PANIC cannot checkpoint"])
        log.stderr = "insufficient permissions"
        self.assertIsNone(guest.diagnostics([], "panic"))
