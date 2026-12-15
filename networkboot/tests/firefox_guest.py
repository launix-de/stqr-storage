#!/usr/bin/env python3
"""Exercise Firefox Snap in a disposable PXE desktop after graphical login."""
import argparse
import base64
import http.server
import json
import os
from pathlib import Path
import re
import secrets
import socket
import subprocess
import tempfile
import threading
import time
import urllib.request


class Page(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        body = b'<!doctype html><h1 id="probe">STQR Firefox</h1>'
        self.send_response(200)
        self.send_header("Content-Type", "text/html")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


def launch(port, profile, url, marker, cold, timeout):
    start = time.monotonic()
    deadline = start + timeout
    http_client = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def request(method, path, body=None):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError(path)
        req = urllib.request.Request(f"http://127.0.0.1:{port}{path}",
                                     None if body is None else json.dumps(body).encode(),
                                     {"Content-Type": "application/json"}, method=method)
        with http_client.open(req, timeout=remaining) as response:
            return json.load(response)["value"]

    while True:
        try:
            if request("GET", "/status")["ready"]:
                break
        except urllib.error.URLError:
            pass
        time.sleep(0.1)
    session = request("POST", "/session", {"capabilities": {"alwaysMatch": {
        "browserName": "firefox", "moz:firefoxOptions": {
            "binary": "/snap/firefox/current/usr/lib/firefox/firefox",
            "args": ["-no-remote", "-profile", str(profile)]}}}})
    path = "/session/" + session["sessionId"]
    try:
        caps = session["capabilities"]
        pid = caps["moz:processID"]
        if not profile.samefile(caps["moz:profile"]):
            raise RuntimeError("Firefox selected an unexpected profile")
        request("POST", path + "/url", {"url": url})
        script = """
        const node = document.querySelector('#probe');
        if (!node || !node.getBoundingClientRect().width) return false;
        if (arguments[0]) localStorage.setItem('probe', arguments[1]);
        return node.innerText === 'STQR Firefox' && localStorage.getItem('probe') === arguments[1];
        """
        if not request("POST", path + "/execute/sync", {"script": script, "args": [cold, marker]}):
            raise RuntimeError("page layout or persisted marker mismatch")
        if not base64.b64decode(request("GET", path + "/screenshot")).startswith(b"\x89PNG\r\n\x1a\n"):
            raise RuntimeError("no rendered PNG")
        elapsed = time.monotonic() - start
    finally:
        request("DELETE", path)
    while Path(f"/proc/{pid}").exists():
        if time.monotonic() >= deadline:
            raise TimeoutError("Firefox failed to exit")
        time.sleep(0.1)
    return round(elapsed, 3)


def exercise(profile, report, timeout):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    with http.server.ThreadingHTTPServer(("127.0.0.1", 0), Page) as server:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        url = f"http://127.0.0.1:{server.server_port}/"
        marker = secrets.token_hex(16)
        with subprocess.Popen(["/snap/bin/geckodriver", "--port", str(port)],
                              stdout=subprocess.DEVNULL) as driver:
            try:
                for phase in ("cold", "warm"):
                    report["phase"] = phase
                    report[phase + "_seconds"] = launch(port, profile, url, marker, phase == "cold", timeout)
            finally:
                if driver.poll() is None:
                    driver.terminate()
                    try:
                        driver.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        driver.kill()
                server.shutdown()


def mount_bucket(path):
    info = subprocess.check_output(["findmnt", "-n", "-o", "FSTYPE,OPTIONS", "-M", str(path)], text=True)
    fs, options = info.split(None, 1)
    match = re.search(r"(?:^|,)bucket=([0-9a-f]{32})(?:,|$)", options.strip())
    if fs != "kstqr" or not match:
        raise RuntimeError(f"expected a KSTQR mount at {path}")
    return match[1]


def diagnostics(args, pattern):
    log = subprocess.run(["journalctl", "-b", "--no-pager", "-o", "cat", *args],
                         text=True, capture_output=True, timeout=15)
    if log.returncode or not log.stdout.strip() or "permissions" in log.stderr or log.stdout.startswith("-- No entries --"):
        return None
    return [line[:220] for line in log.stdout.splitlines() if re.search(pattern, line, re.I)][-10:]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("fixture", choices=("plain", "encrypted"))
    parser.add_argument("home_bucket", help="expected home bucket UUID in 32-digit hex")
    parser.add_argument("--timeout", type=int, default=120)
    args = parser.parse_args()
    report = {"fixture": args.fixture, "phase": "mounts"}
    try:
        if not (os.getenv("DISPLAY") or os.getenv("WAYLAND_DISPLAY")) or os.getuid() == 0:
            raise RuntimeError("run in the disposable user's desktop")
        home = Path.home()
        if mount_bucket(home) != args.home_bucket or mount_bucket("/") == args.home_bucket:
            raise RuntimeError("unexpected root or home bucket")
        base = home / "snap/firefox/common"
        base.mkdir(parents=True, exist_ok=True)
        if profile_mountpoint(base) != home:
            raise RuntimeError("profile is outside the home mount")
        with tempfile.TemporaryDirectory(dir=base, prefix="stqr-test-") as directory:
            exercise(Path(directory), report, args.timeout)
        report["phase"] = "completed"
    except Exception as exc:
        report["failure"] = f"{type(exc).__name__} {exc}"
    for key, flags, pattern in [
        ("snapd", ["-u", "snapd.service"], r"cannot checkpoint|panic:|timed? out|timeout|stale file handle"),
        ("kernel", ["-k"], r"BUG:|Oops:|kernel panic|blocked for more than|kstqr.*(error|fail|stale|timeout)")]:
        try:
            report[key] = diagnostics(flags, pattern)
        except (OSError, subprocess.TimeoutExpired):
            report[key] = None
    print(json.dumps(report, indent=2))
    return int("failure" in report or report["snapd"] != [] or report["kernel"] != [])


def profile_mountpoint(base):
    return Path(subprocess.check_output(["findmnt", "-n", "-o", "TARGET", "-T", str(base)], text=True).strip())


if __name__ == "__main__":
    raise SystemExit(main())
