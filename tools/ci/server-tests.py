#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-3.0-only
"""Discover the complete server suite and partition it across CI processes."""
import argparse
import concurrent.futures
import re
import subprocess


def partition(names, shard, shards, batches):
    """Keep job ownership stable while bounding each race-test process's work."""
    selected = names[shard::shards]
    return [batch for index in range(batches) if (batch := selected[index::batches])]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--shard', type=int, required=True)
    parser.add_argument('--shards', type=int, required=True)
    parser.add_argument('--batches', type=int, default=2,
                        help='parallel disjoint processes inside this CI job (default: 2)')
    parser.add_argument('--list', action='store_true', help='only show the selected tests')
    args = parser.parse_args()
    if not 0 <= args.shard < args.shards:
        parser.error('require 0 <= shard < shards')
    if args.batches < 1:
        parser.error('require batches >= 1')
    output = subprocess.check_output(['go', 'test', '-race', './server', '-list', '.'], text=True)
    names = sorted(line for line in output.splitlines() if re.fullmatch(r'(?:Test|Example|Fuzz)\w+', line))
    if not names or len(names) != len(set(names)):
        raise RuntimeError('empty or duplicate server test discovery')
    selected = names[args.shard::args.shards]
    if not selected:
        raise RuntimeError('empty server shard')
    print(f'Shard {args.shard}/{args.shards}: {len(selected)} of {len(names)} tests/examples/fuzz seeds', flush=True)
    print('\n'.join(selected), flush=True)
    if args.list:
        return
    batches = partition(names, args.shard, args.shards, min(args.batches, len(selected)))

    def run(batch):
        pattern = '^(?:' + '|'.join(re.escape(name) for name in batch) + ')$'
        return subprocess.run(['go', 'test', '-race', './server', '-run', pattern,
                               '-count=1', '-timeout=15m']).returncode

    # Keep the existing four required CI job identities and their 20-minute job
    # watchdog. Independent test processes use both runner CPUs; each retains
    # the existing 15-minute Go watchdog. Always join every batch, even on failure.
    with concurrent.futures.ThreadPoolExecutor(max_workers=len(batches)) as pool:
        results = list(pool.map(run, batches))
    if any(results):
        raise SystemExit(1)


if __name__ == '__main__':
    main()
