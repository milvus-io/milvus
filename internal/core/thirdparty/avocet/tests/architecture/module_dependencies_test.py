# Copyright 2026 Zilliz
# SPDX-License-Identifier: Apache-2.0
import importlib.util
from pathlib import Path
import tempfile
import unittest

spec = importlib.util.spec_from_file_location(
    'dependencies', Path(__file__).resolve().parents[2] / 'tools/check_module_dependencies.py')
dependencies = importlib.util.module_from_spec(spec)
spec.loader.exec_module(dependencies)


class DependenciesTest(unittest.TestCase):
    def test_foundation_responsibilities(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for name in ('error.h', 'region.h', 'term_descriptor.h',
                         'byte_codec.h', 'byte_prefix.h', 'context.h'):
                path = root / 'src/base' / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text('')
            for source, target, valid in (
                ('term_descriptor.h', 'region.h', True),
                ('byte_codec.h', 'error.h', True),
                ('byte_prefix.h', 'context.h', True),
                ('term_descriptor.h', 'byte_codec.h', False),
                ('byte_codec.h', 'term_descriptor.h', False),
                ('error.h', 'term_descriptor.h', False),
                ('region.h', 'error.h', False),
                ('byte_prefix.h', 'byte_codec.h', False),
            ):
                with self.subTest(source=source, target=target):
                    path = root / 'src/base' / source
                    path.write_text(f'#include "base/{target}"\n')
                    self.assertEqual(not dependencies.check(root), valid)
                    path.write_text('')

    def test_backend_boundary_has_no_base_escape_hatch(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            private = root / 'src/engine/value.h'
            private.parent.mkdir(parents=True)
            private.write_text('')
            backend = root / 'backends/example/src/extension/value.h'
            backend.parent.mkdir(parents=True)
            backend.write_text('#include "avocet/extension/builtin_components.h"\n')
            self.assertEqual(dependencies.check(root), [])
            for header in ('engine/value.h', '../../../../src/engine/value.h'):
                backend.write_text(f'#include "{header}"\n')
                self.assertTrue(dependencies.check(root))
            backend.write_text('')
            private.write_text('#include "../../backends/example/src/extension/value.h"\n')
            self.assertTrue(dependencies.check(root))

    def test_edges(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for name in ('base/value.h', 'posting/list.h', 'query/query.h',
                         'engine/engine.h', 'dictionary/dictionary_terms.h', 'dictionary/blocktree/block.h',
                         'dictionary/fst/fst.h'):
                path = root / 'src' / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text('')
            for source, target, valid in (
                ('src/engine/engine.h', 'query/query.h', True),
                ('src/posting/list.h', 'base/value.h', True),
                ('src/base/value.h', 'engine/engine.h', False),
                ('src/posting/list.h', 'query/query.h', False),
                ('src/dictionary/fst/fst.h', 'dictionary/blocktree/block.h', False),
                ('src/dictionary/dictionary_terms.h', 'dictionary/fst/fst.h', False),
                ('src/query/query.h', 'value.h', False),
                ('src/query/query.h', 'base/missing.h', False),
                ('include/avocet/api.h', 'base/value.h', False),
            ):
                with self.subTest(source=source, target=target):
                    path = root / source
                    path.parent.mkdir(parents=True, exist_ok=True)
                    path.write_text(f'#include "{target}"\n')
                    self.assertEqual(not dependencies.check(root), valid)
                    path.write_text('')
            (root / 'src/flat.cpp').write_text('')
            self.assertTrue(dependencies.check(root))


if __name__ == '__main__':
    unittest.main()
