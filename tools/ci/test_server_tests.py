# SPDX-License-Identifier: GPL-3.0-only
import collections
import importlib.util
import pathlib
import sys
import types
import unittest
from unittest import mock

spec = importlib.util.spec_from_file_location('server_tests', pathlib.Path(__file__).with_name('server-tests.py'))
server_tests = importlib.util.module_from_spec(spec)
spec.loader.exec_module(server_tests)


class ServerTestPartition(unittest.TestCase):
    def test_complete_disjoint_coverage_including_examples_and_fuzz(self):
        names = ['ExampleOne', 'FuzzOne', *[f'TestCase{i}' for i in range(1165)]]
        for shards in (1, 4, 8):
            for batches in (1, 2, 5):
                groups = [batch for shard in range(shards)
                          for batch in server_tests.partition(names, shard, shards, batches)]
                self.assertEqual(collections.Counter(name for batch in groups for name in batch),
                                 collections.Counter(names))
                for shard in range(shards):
                    selected = [name for batch in server_tests.partition(names, shard, shards, batches)
                                for name in batch]
                    self.assertCountEqual(selected, names[shard::shards])

    def test_no_empty_processes(self):
        self.assertEqual(server_tests.partition(['TestOne'], 0, 1, 5), [['TestOne']])

    def test_failure_does_not_skip_other_batch_or_relax_watchdog(self):
        commands = []
        def run(command):
            commands.append(command)
            return types.SimpleNamespace(returncode=1 if 'TestA' in command[5] else 0)
        with mock.patch.object(sys, 'argv', ['server-tests.py', '--shard', '0', '--shards', '1']), \
             mock.patch.object(server_tests.subprocess, 'check_output', return_value='TestA\nTestB\n'), \
             mock.patch.object(server_tests.subprocess, 'run', side_effect=run):
            with self.assertRaises(SystemExit) as caught:
                server_tests.main()
        self.assertEqual(caught.exception.code, 1)
        self.assertEqual(len(commands), 2)
        for command in commands:
            self.assertEqual(command[-2:], ['-count=1', '-timeout=15m'])
        self.assertEqual(len({command[5] for command in commands}), 2)

    def test_list_does_not_run_batches(self):
        with mock.patch.object(sys, 'argv', ['server-tests.py', '--shard', '0', '--shards', '1', '--list']), \
             mock.patch.object(server_tests.subprocess, 'check_output', return_value='TestA\n'), \
             mock.patch.object(server_tests.subprocess, 'run') as run:
            server_tests.main()
            run.assert_not_called()


if __name__ == '__main__':
    unittest.main()
