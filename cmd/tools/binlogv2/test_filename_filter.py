"""Offline regression tests for the MinIO tools' filename expressions."""

import contextlib
import io
from pathlib import Path
import subprocess
import sys
from types import SimpleNamespace
import unittest
from unittest import mock

import minio_client
import minio_parquet_analyzer


MODULES = (minio_client, minio_parquet_analyzer)
TOOL_DIR = Path(__file__).resolve().parent


class FilenameFilterTest(unittest.TestCase):
    def assert_matches(self, expression, names, expected):
        objects = [{'name': name} for name in names]
        for module in MODULES:
            with self.subTest(tool=module.__name__, expression=expression):
                analyzer = module.MinioParquetAnalyzer.__new__(module.MinioParquetAnalyzer)
                result = analyzer.filter_objects(objects, contains=expression)
                self.assertEqual([obj['name'] for obj in result], expected)
                for obj in result:
                    self.assertTrue(any(obj is original for original in objects))

    def test_grouped_or_and_log(self):
        self.assert_matches(
            '(insert,delete)&log',
            ['insert_log', 'delete_log', 'insert_bin', 'other_log',
             'false_log', 'true_log', 'false_delete_log'],
            ['insert_log', 'delete_log', 'false_delete_log'],
        )

    def test_two_groups(self):
        self.assert_matches(
            '(insert,delete)&(log,bin)',
            ['insert_log', 'delete_bin', 'insert_data', 'stats_log',
             'true', 'false', 'false_log'],
            ['insert_log', 'delete_bin'],
        )

    def test_nested_groups_and_whitespace(self):
        self.assert_matches(
            ' (( insert , delete ) & ( log , ( bin & raw ) )) ',
            ['insert_log', 'delete_bin_raw', 'insert_bin', 'stats_log',
             'true', 'false'],
            ['insert_log', 'delete_bin_raw'],
        )

    def test_ungrouped_operator_order(self):
        # Existing behavior splits on & first: (insert OR delete) AND log.
        self.assert_matches(
            'insert,delete&log',
            ['insert_bin', 'delete_log', 'insert_log', 'other_log'],
            ['delete_log', 'insert_log'],
        )
        self.assert_matches(
            'insert&log,bin',
            ['insert_bin', 'delete_log', 'insert_log', 'other_bin'],
            ['insert_bin', 'insert_log'],
        )

    def test_explicit_groups_override_operator_order(self):
        self.assert_matches(
            'insert,(delete&log)',
            ['insert_bin', 'delete_log', 'delete_bin', 'true', 'false'],
            ['insert_bin', 'delete_log'],
        )

    def test_true_false_are_literal_keywords(self):
        names = ['true_log', 'false_log', 'insert_log', 'TRUE_log']
        self.assert_matches('true', names, ['true_log'])
        self.assert_matches('false', names, ['false_log'])
        self.assert_matches('(true,false)&log', names, ['true_log', 'false_log'])

    def test_simple_and_empty_expressions(self):
        names = ['insert_log', 'delete_log', 'insert_bin', 'INSERT_log']
        self.assert_matches(' insert ', names, ['insert_log', 'insert_bin'])
        self.assert_matches('insert,delete', names, names[:3])
        self.assert_matches('insert&log', names, ['insert_log'])
        self.assert_matches('', names, names)
        self.assert_matches('   ', names, names)
        self.assert_matches('insert,', names, names)

    def test_contains_combines_with_existing_filters(self):
        objects = [
            {'name': 'files/insert_log.parquet', 'size': 2 * 1024 * 1024},
            {'name': 'files/delete_log.parquet', 'size': 512},
            {'name': 'other/insert_log.parquet', 'size': 2 * 1024 * 1024},
            {'name': 'files/insert_log.bin', 'size': 2 * 1024 * 1024},
        ]
        for module in MODULES:
            with self.subTest(tool=module.__name__):
                analyzer = module.MinioParquetAnalyzer.__new__(module.MinioParquetAnalyzer)
                self.assertEqual(analyzer.filter_objects(
                    objects, prefix='files/', suffix='.parquet',
                    contains='(insert,delete)&log', size_min=1, size_max=3,
                ), objects[:1])

    def test_cli_list_paths_apply_expression(self):
        names = ['insert_log.parquet', 'delete_log.parquet', 'false_log.parquet']
        listed = [SimpleNamespace(object_name=name, size=1024,
                                  last_modified=None, etag='etag') for name in names]
        for module, flag in ((minio_client, '--list-objects'),
                             (minio_parquet_analyzer, '--list-files')):
            with self.subTest(tool=module.__name__):
                output = io.StringIO()
                args = [module.__file__, '--endpoint', 'localhost', '--bucket', 'bucket',
                        flag, '--filter-contains', '(insert,delete)&log']
                with mock.patch.object(module, 'Minio') as client, \
                        mock.patch.object(sys, 'argv', args), \
                        contextlib.redirect_stdout(output):
                    client.return_value.list_objects.return_value = listed
                    module.main()
                self.assertIn('  - insert_log.parquet', output.getvalue())
                self.assertIn('  - delete_log.parquet', output.getvalue())
                self.assertNotIn('  - false_log.parquet', output.getvalue())

    def test_script_and_module_entry_points(self):
        for module in MODULES:
            name = module.__name__
            for command, cwd in (([str(TOOL_DIR / (name + '.py')), '--help'], TOOL_DIR),
                                 (['-m', 'binlogv2.' + name, '--help'], TOOL_DIR.parent)):
                with self.subTest(command=command):
                    result = subprocess.run([sys.executable] + command, cwd=cwd,
                                            capture_output=True, text=True)
                    self.assertEqual(result.returncode, 0, result.stderr)
                    self.assertIn('--filter-contains', result.stdout)


if __name__ == '__main__':
    unittest.main()
