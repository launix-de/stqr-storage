#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-3.0-only
"""Measure buffered write/close separately from an explicit durability fence.

Usage: python3 close_bench.py /path/to/disposable-test-mount
Creates and removes a unique directory. sync -f covers the whole mounted fs;
use an otherwise idle test mount for comparable results.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mount", type=Path)
    parser.add_argument("--small-files", type=int, default=16)
    parser.add_argument("--large-mib", type=int, default=16)
    args = parser.parse_args()
    if args.small_files < 1 or args.large_mib < 1:
        parser.error("file counts and sizes must be positive")
    block = os.urandom(65536)
    with tempfile.TemporaryDirectory(prefix="kstqr-close-bench-", dir=args.mount) as tmp:
        root = Path(tmp)
        files = [root / f"small-{n:03}" for n in range(args.small_files)]
        large = root / "sequential"
        for path in files + [large]:
            path.touch()
        report = {"small_files": args.small_files, "small_bytes_each": len(block)}
        totals = dict(open_s=0.0, write_s=0.0, close_s=0.0)
        start = time.monotonic()
        for path in files:
            tick = time.monotonic()
            fd = os.open(path, os.O_WRONLY)
            totals["open_s"] += time.monotonic() - tick
            try:
                tick = time.monotonic()
                assert os.write(fd, block) == len(block)
                totals["write_s"] += time.monotonic() - tick
            finally:
                tick = time.monotonic()
                os.close(fd)
                totals["close_s"] += time.monotonic() - tick
        report["small"] = dict(totals, elapsed_s=time.monotonic() - start)
        fd = os.open(large, os.O_WRONLY)
        try:
            tick = time.monotonic()
            for _ in range(args.large_mib * 16):
                assert os.write(fd, block) == len(block)
            report["sequential_write_s"] = time.monotonic() - tick
        finally:
            tick = time.monotonic()
            os.close(fd)
            report["sequential_close_s"] = time.monotonic() - tick
        report["sequential_bytes"] = args.large_mib << 20
        tick = time.monotonic()
        subprocess.run(["sync", "-f", str(root)], check=True)
        report["syncfs_s"] = time.monotonic() - tick
        report["write_close_sync_s"] = time.monotonic() - start
        # Buffered acceptance rates are not device throughput. Check all bytes
        # after the explicit fence and report its cost separately above.
        assert all(path.read_bytes() == block for path in files)
        digest = hashlib.sha256()
        for _ in range(args.large_mib * 16):
            digest.update(block)
        assert hashlib.sha256(large.read_bytes()).digest() == digest.digest()
        report["integrity"] = "PASS"
        print(json.dumps(report, sort_keys=True))


if __name__ == "__main__":
    main()
