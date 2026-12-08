#!/usr/bin/env python3
# Copyright 2026 Zilliz
# SPDX-License-Identifier: Apache-2.0
"""Check direct private includes; this is not a semantic C++ dependency analysis."""
import re
import sys
from pathlib import Path

ALLOWED = {
    'base': set(),
    'storage': {'base'},
    'posting': {'storage', 'base'},
    'position': {'storage', 'base'},
    'dictionary': {'posting', 'position', 'base'},
    'build': {'posting', 'position', 'storage', 'base'},
    'query': {'dictionary', 'posting', 'position', 'storage', 'base'},
    'engine': {'query', 'build', 'dictionary', 'posting', 'position', 'storage', 'base'},
}
DICTIONARIES = {'numeric', 'bytes', 'blocktree', 'fst', 'inline', 'matching'}
# Value types must not become a transitive gateway to codecs or error handling.
FOUNDATION_HEADERS = {
    'base/error.h': set(),
    'base/region.h': set(),
    'base/term_descriptor.h': {'base/region.h'},
    'base/byte_codec.h': {'base/error.h'},
    'base/byte_prefix.h': {'base/context.h'},
}
INCLUDE = re.compile(r'^\s*#\s*include\s*[<"]([^">]+)[">]', re.MULTILINE)


def check(root):
    src = root / 'src'
    files = sorted(p for p in src.rglob('*') if p.suffix in {'.h', '.cpp'})
    headers = {p.relative_to(src).as_posix() for p in files if p.suffix == '.h'}
    names = {Path(h).name for h in headers}
    errors = []
    for path in files + sorted((root / 'include').rglob('*.h')):
        public = not path.is_relative_to(src)
        relative = path.relative_to(root if public else src)
        module = relative.parts[0]
        if not public and (len(relative.parts) < 2 or module not in ALLOWED):
            errors.append(f'{relative}: unclassified source')
            continue
        if module == 'dictionary' and len(relative.parts) > 2 and relative.parts[1] not in DICTIONARIES:
            errors.append(f'{relative}: unclassified dictionary')
        for header in INCLUDE.findall(path.read_text()):
            resolved = (path.parent / header).resolve()
            if resolved.is_relative_to((root / 'backends').resolve()) or header.startswith('backends/'):
                errors.append(f'{relative}: base includes backend implementation {header}')
                continue
            parts = Path(header).parts
            internal = header in headers
            if not internal:
                # Basenames, src/ prefixes and relative paths must not hide edges.
                if (Path(header).name in names or header.startswith('src/') or
                        (parts and parts[0] in ALLOWED)) and not header.startswith('avocet/'):
                    errors.append(f'{relative}: unresolved private include {header}')
                continue
            target = parts[0]
            if public:
                errors.append(f'{relative}: public header includes private {header}')
            elif (relative.as_posix() in FOUNDATION_HEADERS and
                  header not in FOUNDATION_HEADERS[relative.as_posix()]):
                errors.append(f'{relative}: unrelated foundation dependency on {header}')
            elif target != module and target not in ALLOWED[module]:
                errors.append(f'{relative}: forbidden dependency on {header}')
            elif (module == target == 'dictionary' and len(relative.parts) == 2
                  and relative.name not in {'byte_dictionary_view.h', 'byte_dictionary_view.cpp'}
                  and len(parts) > 2):
                errors.append(f'{relative}: common definition depends on codec {header}')
            elif module == target == 'dictionary' and len(relative.parts) > 2:
                # Leaf codecs can use common definitions and matching, not sibling codecs.
                own = relative.parts[1]
                if len(parts) > 2 and parts[1] not in {own, 'matching'}:
                    errors.append(f'{relative}: sibling codec dependency on {header}')
                elif len(parts) == 2 and parts[1] == 'byte_dictionary_view.h':
                    errors.append(f'{relative}: leaf depends on dictionary dispatcher')
    # A backend may include its own headers and public dependencies, never base src.
    for path in sorted((root / 'backends').rglob('*')):
        if path.suffix not in {'.h', '.cpp'}:
            continue
        for header in INCLUDE.findall(path.read_text()):
            resolved = (path.parent / header).resolve()
            if (header in headers or resolved.is_relative_to(src.resolve()) or
                    header.startswith('src/') or
                    (Path(header).name in names and not header.startswith('avocet/')
                     and not resolved.is_file())):
                errors.append(f'{path.relative_to(root)}: backend includes private {header}')
    return errors


if __name__ == '__main__':
    errors = check(Path(__file__).resolve().parents[1])
    if errors:
        print('\n'.join(errors), file=sys.stderr)
        sys.exit(1)
    print('Avocet module dependencies passed')
