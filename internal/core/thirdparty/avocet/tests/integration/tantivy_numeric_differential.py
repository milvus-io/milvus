#!/usr/bin/env python3
# Copyright 2026 Zilliz
# SPDX-License-Identifier: Apache-2.0
"""Compare numeric/byte/UTF-8 keyword queries with the pinned Tantivy reference."""
import argparse
import random
import struct
import subprocess
import tempfile
from pathlib import Path

MASK = (1 << 64) - 1
# Pinned Tantivy truncates serialized terms to u16::MAX, including 5 metadata bytes.
TANTIVY_BYTE_LIMIT = 65535 - 5
# Text indexing drops entire tokens above MAX_TOKEN_LEN; it does not truncate.
TANTIVY_TEXT_LIMIT = 65535 - 5
# Reproduced exact query shapes; other reference compilation failures stay fatal.
CONTAINS_STATE_LIMITS = (("emoji-limit", ("😀" * 128).encode()),
                         ("missing-emoji-limit", b"gnissim-" + ("😀" * 128).encode()))
REFERENCE_STATE_LIMIT_LABELS = {"utf8-prefix-limit", "utf8-suffix-limit", "utf8-contains-limit", "utf8-like-ascii-limit",
                                "utf8-like-unicode-limit", "utf8-like-wildcard-limit"} | {
    "utf8-contains-" + profile + "-" + name
    for profile in ("prefix", "oversized") for name, _ in CONTAINS_STATE_LIMITS}
TYPES = {1: ("int64", 64), 2: ("bool", 1), 3: ("int8", 8),
         4: ("int16", 16), 5: ("int32", 32), 6: ("float64", 64),
         7: ("float32", 32)}


def special_values(kind, width):
    if kind == 2:
        return [0, 1]
    if kind in (6, 7):
        sign = 1 << (width - 1)
        if kind == 6:
            positive = [0, 1, 0xfffffffffffff, 0x10000000000000,
                        0x7fefffffffffffff, 0x7ff0000000000000,
                        0x7ff0000000000001, 0x7ff8000000000000,
                        0x7ff8000000000001, 0x7fffffffffffffff]
            fmt, integer, exact = ">d", ">Q", 53
        else:
            positive = [0, 1, 0x7fffff, 0x800000, 0x7f7fffff,
                        0x7f800000, 0x7f800001, 0x7fc00000,
                        0x7fc00001, 0x7fffffff]
            fmt, integer, exact = ">f", ">I", 24
        for value in (0.5, 1, 2, (1 << exact) - 1, 1 << exact,
                      (1 << exact) + 2, 1 << 63):
            positive.append(struct.unpack(integer, struct.pack(fmt, value))[0])
        return positive + [value | sign for value in positive]
    limit = 1 << (width - 1)
    values = [-limit, -limit + 1, -2, -1, 0, 1, 2, limit - 2, limit - 1]
    if width == 64:
        values += [-(1 << 53) - 1, -(1 << 53), (1 << 53) - 1,
                   1 << 53, (1 << 53) + 1]
    return [value & MASK for value in values]


def fixture(kind, empty):
    _, width = TYPES[kind]
    rng = random.Random(0x41564F434554 + kind)
    pool = special_values(kind, width)

    def random_value():
        bits = rng.getrandbits(width)
        if kind not in (2, 6, 7) and bits & (1 << (width - 1)):
            bits -= 1 << width
        return bits & MASK

    rows = [[]]
    if empty:
        rows *= 7
    else:
        rows += [[value] for value in pool]
        while len(rows) < 1537:
            row = len(rows)
            values = [] if row % 11 == 0 else [random_value()]
            if values and row % 3 == 0:
                values.append(rng.choice(pool))
            if values and row % 5 == 0:
                values.append(values[0])
            rows.append(values)
    queries = [[0, 0]] + [[0, 1, value] for value in pool]
    for _ in range(100):
        values = [rng.choice(pool) if rng.randrange(2) else random_value()
                  for _ in range(rng.randrange(20))]
        queries.append([0, len(values), *values])
    if not empty:
        for count in (9999, 10000, 10001):
            values = [pool[i % len(pool)] for i in range(count)]
            queries.append([0, count, *values])
    queries.append([1, 0, 0, 0, 0])
    for value in pool:
        for mode in (1, 2):
            queries += [[1, mode, value, 0, 0], [1, 0, 0, mode, value]]
    # Include all signed-zero, infinity and NaN combinations, plus integer limits.
    edges = pool[:10] + pool[len(pool) // 2:len(pool) // 2 + 10]
    for lo in edges:
        for hi in edges:
            for lm in (1, 2):
                for um in (1, 2):
                    queries.append([1, lm, lo, um, hi])
    for _ in range(250):
        lo = rng.choice(pool) if rng.randrange(2) else random_value()
        hi = rng.choice(pool) if rng.randrange(2) else random_value()
        queries.append([1, rng.randrange(3), lo, rng.randrange(3), hi])
    return rows, queries


def byte_fixture(profile):
    if profile == "oversized":
        prefix = b"q" * TANTIVY_BYTE_LIMIT
        values = [b"", b"r" * 65529, b"s" * 65530, b"t" * 65531,
                  prefix, prefix + b"a", prefix + b"b", b"q" * 70001 + b"a", b"z" * 131073]
        rows = [[]] + [[key] for key in values] + [[values[-2], values[-2]]]
        queries = [[0, 1, key] for key in values]
        queries += [[0, 1, key[:TANTIVY_BYTE_LIMIT]] for key in values]
        for key in values:
            queries += [[1, 1, key, 1, key], [1, 2, key, 0, b""], [1, 0, b"", 2, key]]
        queries.append([1, 0, b"", 0, b""])
        for count in (9999, 10000, 10001):
            queries.append([0, count, *([b"absent"] * (count - 1)), values[-2]])
        return rows, queries
    rng = random.Random(0x4259544553)
    edges = [b"", b"\x00", b"\x00\x00", b"\x00\xff", b"a", b"a\x00", b"a\x00b",
             b"a\xff", b"ab", b"b", "é".encode(), "中😀".encode(), b"\xff", b"\xff\x00",
             b"\xff\xff", b"\xc0\xaf", b"\xed\xa0\x80"]
    pool = edges + [bytes([i]) for i in range(256)]
    if profile == "empty":
        rows = [[] for _ in range(7)]
    elif profile == "singleton":
        rows = [[], [b""], []]
    elif profile == "prefix":
        prefix = b"p" * 4096
        values = [prefix + i.to_bytes(4, "big") for i in range(1027)]
        values += [b"q" * 65529 + b"a", b"q" * 65529 + b"b"]
        rows = [[], [b""]] + [[key, key] if i % 5 == 0 else [key]
                              for i, key in enumerate(values)]
        pool = [b"", b"p", b"q", values[0], values[510], values[511],
                values[512], values[1023], values[-3], *values[-2:]]
        edges = pool[:-2]
    else:
        rows = [[]] + [[value] for value in pool]
        while len(rows) < 2049:
            row = len(rows)
            values = [] if row % 11 == 0 else [b"\x80" + row.to_bytes(4, "big") + rng.randbytes(row % 31)]
            if values and row % 3 == 0:
                values += [b"shared", rng.choice(pool)]
            if values and row % 5 == 0:
                values.append(values[0])
            rows.append(values)
    queries = [[0, 0]] + [[0, 1, value] for value in pool]
    terms = sorted({key for values in rows for key in values})
    for ordinal in (0, 1, 510, 511, 512, 513, 1023, 1024, len(terms) - 1):
        if 0 <= ordinal < len(terms):
            key = terms[ordinal]
            queries += [[0, 2, key, key + b"\x00"], [1, 1, key, 2, key + b"\x00"]]
    for _ in range(100):
        values = [rng.choice(pool) if rng.randrange(2) else rng.randbytes(rng.randrange(20))
                  for _ in range(rng.randrange(20))]
        queries.append([0, len(values), *values])
    if profile == "binary":
        for count in (9999, 10000, 10001):
            values = [pool[i % len(pool)] for i in range(count)]
            queries.append([0, count, *values])
    queries.append([1, 0, b"", 0, b""])
    for value in pool:
        for mode in (1, 2):
            queries += [[1, mode, value, 0, b""], [1, 0, b"", mode, value]]
    for lo in edges:
        for hi in edges:
            for lm in (1, 2):
                for um in (1, 2):
                    queries.append([1, lm, lo, um, hi])
    for _ in range(100):
        queries.append([1, rng.randrange(3), rng.choice(pool), rng.randrange(3), rng.choice(pool)])
    return rows, queries


def utf8_fixture(profile):
    if profile == "oversized":
        rows, queries = byte_fixture("oversized")  # Existing long ASCII keys are valid UTF-8.
        values = ["中" * 21843, "中" * 21843 + "a", "中" * 21843 + "é",
                  "😀" * 16382 + "é", "😀" * 16382 + "中"]
        for value in values:
            key = value.encode()
            rows.append([key])
            queries += [[0, 1, key], [1, 1, key, 1, key],
                        [1, 2, key, 0, b""], [1, 0, b"", 2, key]]
        return rows, queries
    rng = random.Random(0x55544638)
    edges = ["", "\0", "a\0b", "A", "a", "a b", "a\nb", "é", "e\u0301",
             "ß", "İ", "中", "😀", "👩\u200d💻", "\ufeff", "\uffff", "\U0010ffff"]
    scalars = [0x7f, 0x80, 0x7ff, 0x800, 0xd7ff, 0xe000, 0xfffe, 0x10000,
               0x1fffe, 0x1ffff, 0x10fffe]
    pool = [value.encode() for value in edges + [chr(cp) for cp in scalars]]
    edges = pool[:len(edges)]

    def random_key():
        # Draw Unicode scalar values without using a native codec or normalization.
        points = [rng.randrange(0x110000) for _ in range(rng.randrange(12))]
        return "".join(chr(cp if not 0xd800 <= cp <= 0xdfff else 0xfffd)
                       for cp in points).encode()

    if profile == "empty":
        rows = [[] for _ in range(7)]
    elif profile == "singleton":
        rows = [[], [b""], []]
    elif profile == "prefix":
        values = [("中" * 1365 + f"{i:04}").encode() for i in range(1027)]
        values += [("😀" * 16382 + "é").encode(), ("😀" * 16382 + "ê").encode()]
        rows = [[], [b""]] + [[key, key] if i % 5 == 0 else [key]
                              for i, key in enumerate(values)]
        pool = [b"", "中".encode(), "😀".encode(), values[0], values[510], values[511],
                values[512], values[1023], values[-3], *values[-2:]]
        edges = pool[:-2]
    else:
        rows = [[]] + [[key] for key in pool]
        while len(rows) < 2049:
            row = len(rows)
            values = [] if row % 11 == 0 else [random_key()]
            if values and row % 3 == 0:
                values += ["共通".encode(), rng.choice(pool)]
            if values and row % 5 == 0:
                values.append(values[0])
            rows.append(values)
    queries = [[0, 0], [1, 0, b"", 0, b""]] + [[0, 1, key] for key in pool]
    terms = sorted({key for values in rows for key in values})
    for ordinal in (0, 1, 510, 511, 512, 513, 1023, 1024, len(terms) - 1):
        if 0 <= ordinal < len(terms):
            key = terms[ordinal]
            queries += [[0, 2, key, key + b"\0"], [1, 1, key, 2, key + b"\0"]]
    for _ in range(100):
        values = [rng.choice(pool) if rng.randrange(2) else random_key()
                  for _ in range(rng.randrange(20))]
        queries.append([0, len(values), *values])
    if profile == "unicode":
        for count in (9999, 10000, 10001):
            queries.append([0, count, *[pool[i % len(pool)] for i in range(count)]])
    for key in pool:
        for mode in (1, 2):
            queries += [[1, mode, key, 0, b""], [1, 0, b"", mode, key]]
    for lo in edges:
        for hi in edges:
            for lm in (1, 2):
                for um in (1, 2):
                    queries.append([1, lm, lo, um, hi])
    for _ in range(100):
        queries.append([1, rng.randrange(3), rng.choice(pool), rng.randrange(3), rng.choice(pool)])
    return rows, queries


def prefix_fixture(profile):
    if profile == "limit":
        key = b"x" * 2048
        return [[key], [b"other"], []], [[2, key]]
    rows, _ = utf8_fixture(profile)
    literals = [b"", b"\0", b"a\0", b"a", b"A", b"a\n", b".*", b"[x]", b"a+b",
                b"(x)", b"a?", b"a|", b"\\", b"^$", "中".encode(), "😀".encode(),
                "é".encode(), "e\u0301".encode(), "\U0010ffff".encode()]
    if profile == "unicode":
        rows += [[key + suffix] for key in literals for suffix in (b"", b"\nrest", b"\0end")]
    terms = sorted({key for values in rows for key in values})
    prefixes = set(literals)
    for index in sorted({0, 1, 510, 511, 512, 513, 1023, 1024, len(terms) - 1} |
                        set(range(0, len(terms), max(1, len(terms) // 32)))):
        if 0 <= index < len(terms):
            text = terms[index].decode("utf-8")
            # Long query compilation limits are separately characterized below.
            for count in (1, 2, 7, 64, min(len(text), 128)):
                prefix = text[:count].encode()
                prefixes.add(prefix)
                prefixes.add(prefix + b"-missing")
    return rows, [[2, key] for key in sorted(prefixes)]


def suffix_fixture(profile):
    # Reverse scalar strings, not encoded bytes; preserves all valid UTF-8 edges.
    rows, queries = prefix_fixture(profile)
    reverse = lambda key: key.decode("utf-8")[::-1].encode()
    rows = [[reverse(key) for key in row] for row in rows]
    queries = [[3, reverse(q[1])] for q in queries]
    if profile == "unicode":
        for literal in (b"%", b"_", b"a%_", b"tail\\", b".*", b"a\nb", b"a\0b"):
            rows += [[b"start" + literal], [literal + b"extra"]]
            queries.append([3, literal])
    return rows, queries


def contains_fixture(profile):
    rows, queries = suffix_fixture(profile)
    queries = [[4, q[1]] for q in queries]
    if profile == "unicode":
        rows += [[b"before" + q[1] + b"after"] for q in queries[:64]]
        rows += [[b"abababa"], [b"aaaabaaa"], [b"ababXaba"], [b"aaaa"]]
        queries += [[4, key] for key in (b"ababa", b"aaba", b"aa", b"aabaaa", b"bababab")]
    return rows, queries


def like_fixture(profile):
    if profile == "ascii-limit":
        text, pattern = "x" * 2048, "x" * 2048
    elif profile == "unicode-limit":
        text, pattern = "😀" * 128, "%" + "😀" * 128 + "%"
    elif profile == "wildcard-limit":
        text, pattern = "中" * 512, "_" * 512
    else:
        rows, _ = utf8_fixture(profile)
        patterns = {"", "%", "_", "__", "%_%", "a%", "%a", "%a%", "a_b",
                    r"\%", r"\_", r"\\", r"\a", r"\中", ".*", "[x]", "(?i)a",
                    "%\0%", "%\n%", "中_", "%😀%", "é", "e\u0301", "%%%", "%a%a%"}
        if profile == "unicode":
            rows += [[v.encode()] for v in ("%", "_", "\\", "a%b", "a_b", "a\nb", "a\0b",
                                            "[x]", "(?i)a", "x.*y", "中😀", "aabaaa")]
        terms = sorted({key for values in rows for key in values})
        escape = lambda text: text.replace("\\", "\\\\").replace("%", r"\%").replace("_", r"\_")
        for index in sorted({0, 1, 510, 511, 512, 513, 1023, 1024, len(terms)-1} |
                            set(range(0, len(terms), max(1, len(terms)//24)))):
            if 0 <= index < len(terms):
                text = terms[index].decode()
                for count in (1, 2, 7, 16):
                    head, tail = escape(text[:count]), escape(text[-count:])
                    patterns.update((head + "%", "%" + tail, "%" + head + "%",
                                     "_" * min(len(text), count), head))
        return rows, [[5, p.encode()] for p in sorted(patterns)]
    return [[], [text.encode()], [("a" + text + "z").encode()], [b""]], [[5, pattern.encode()]]


def like_tokens(pattern):
    text = pattern.decode("latin1") if isinstance(pattern, bytes) else pattern
    tokens, i = [], 0
    while i < len(text):
        unit = text[i]
        if unit == "\\":
            i += 1
            if i == len(text):
                raise ValueError("trailing LIKE escape")
            tokens.append(("literal", text[i]))
        else:
            tokens.append((unit if unit in "%_" else "literal", unit))
        i += 1
    return tokens


def like_masks(key):
    text = key.decode("latin1") if isinstance(key, bytes) else key
    columns = {}
    for index, unit in enumerate(text, 1):
        column = columns.setdefault(unit, None)
        if column is None:
            column = columns[unit] = bytearray((len(text) + 8) // 8)
        column[index // 8] |= 1 << (index % 8)
    return len(text), {k: int.from_bytes(v, "little") for k, v in columns.items()}


def like_result(tokens, length, columns):
    # DP positions stored as bits; '%' reaches every position after the first hit.
    row, mask = 1, (1 << (length + 1)) - 1
    for kind, unit in tokens:
        if not row:
            return False
        if kind == "%":
            row = mask ^ ((row & -row) - 1)
        else:
            row = (row << 1) & (mask if kind == "_" else columns.get(unit, 0))
    return bool(row & (1 << length))


def utf8_results(rows, queries):
    # Compare decoded scalar strings in Python, independently of native byte ordering.
    return key_results([[key.decode("utf-8") for key in values] for values in rows],
                       [[v.decode("utf-8") if isinstance(v, bytes) else v for v in q]
                        for q in queries])


def key_results(rows, queries):
    postings = {}
    for row, values in enumerate(rows):
        for key in values:
            postings[key] = postings.get(key, 0) | (1 << row)
    like_keys = [(like_masks(k), docs) for k, docs in postings.items()] if any(q[0] == 5 for q in queries) else []
    results = []
    for op, *args in queries:
        matches = 0
        if op == 0:
            count, *values = args
            assert count == len(values)
            for key in values:
                matches |= postings.get(key, 0)
        elif op == 5:
            tokens = like_tokens(args[0])
            for (length, columns), docs in like_keys:
                if like_result(tokens, length, columns):
                    matches |= docs
        elif op in (2, 3, 4):
            literal, = args
            for key, docs in postings.items():
                match = (key.startswith(literal) if op == 2 else
                         key.endswith(literal) if op == 3 else literal in key)
                if match:
                    matches |= docs
        else:
            assert op == 1
            lm, lo, um, hi = args
            for key, docs in postings.items():
                if (lm == 0 or key > lo or (lm == 1 and key == lo)) and (um == 0 or key < hi or (um == 1 and key == hi)):
                    matches |= docs
        results.append([(matches >> bit) & MASK for bit in range(0, len(rows), 64)])
    return results


def compare_results(label, rows, queries, actual, expected, names):
    assert len(actual) == len(expected) == len(queries)
    for index, (left, right) in enumerate(zip(actual, expected)):
        assert len(left) == len(right) == (len(rows) + 63) // 64
        for word, (a, e) in enumerate(zip(left, right)):
            difference = a ^ e
            if difference:
                row = word * 64 + (difference & -difference).bit_length() - 1
                raise AssertionError(f"{label}: query {index}, row {row}: "
                                     f"{names[0]}={bool(a & (1 << (row % 64)))} "
                                     f"{names[1]}={bool(e & (1 << (row % 64)))}; "
                                     f"operation={str(queries[index])[:180]}; "
                                     f"row values={str(rows[row])[:180]}")


def fixtures(family):
    if family in ("numeric", "all"):
        for kind, (name, _) in TYPES.items():
            for empty in (False, True):
                yield kind, name + ("-empty" if empty else ""), fixture(kind, empty)
    if family in ("bytes", "all"):
        for profile in ("binary", "prefix", "empty", "singleton", "oversized"):
            yield 8, "bytes-" + profile, byte_fixture(profile)
    if family in ("utf8", "all"):
        for profile in ("unicode", "prefix", "empty", "singleton", "oversized"):
            yield 9, "utf8-" + profile, utf8_fixture(profile)
    if family in ("prefix", "all"):
        for profile in ("unicode", "prefix", "empty", "singleton", "oversized", "limit"):
            yield 9, "utf8-prefix-" + profile, prefix_fixture(profile)
    if family in ("suffix", "all"):
        for profile in ("unicode", "prefix", "empty", "singleton", "oversized", "limit"):
            yield 9, "utf8-suffix-" + profile, suffix_fixture(profile)
    if family in ("contains", "all"):
        for profile in ("unicode", "prefix", "empty", "singleton", "oversized", "limit"):
            rows, queries = contains_fixture(profile)
            rejected = []
            for name, literal in CONTAINS_STATE_LIMITS:
                failed = [q for q in queries if q[1] == literal]
                if failed:
                    assert len(failed) == 1
                    rejected.append((name, failed))
                    queries = [q for q in queries if q[1] != literal]
            yield 9, "utf8-contains-" + profile, (rows, queries)
            for name, failed in rejected:
                # Preserve original rows/native coverage in separate error fixtures.
                yield 9, "utf8-contains-" + profile + "-" + name, (rows, failed)
    if family in ("like", "all"):
        for profile in ("unicode", "prefix", "empty", "singleton", "oversized",
                        "ascii-limit", "unicode-limit", "wildcard-limit"):
            yield 9, "utf8-like-" + profile, like_fixture(profile)


def token(value):
    return (value.hex() or "-") if isinstance(value, bytes) else str(value)


def read_results(path, rows, queries):
    lines = path.read_text().splitlines()
    if len(lines) != queries:
        raise AssertionError(f"{path}: expected {queries} results, got {len(lines)}")
    results = []
    for index, line in enumerate(lines):
        words = [int(word, 16) for word in line.split()]
        if len(words) != (rows + 63) // 64 or any(word < 0 or word > MASK for word in words):
            raise AssertionError(f"{path}: malformed bitmap at query {index}")
        if rows % 64 and words[-1] >> (rows % 64):
            raise AssertionError(f"{path}: nonzero bits beyond row count at query {index}")
        results.append(words)
    return results


def run(args, directory):
    total = count = differences = reference_errors = 0
    for kind, label, (rows, queries) in fixtures(args.family):
        path = directory / (label + ".input")
        with path.open("w") as output:
            output.write(f"{kind} {len(rows)} {len(queries)}\n")
            for values in rows:
                output.write(" ".join(map(token, [len(values), *values])) + "\n")
            for query in queries:
                output.write(" ".join(map(token, query)) + "\n")
        results = []
        for engine, program in (("native", args.native), ("tantivy", args.tantivy)):
            target = directory / (label + "." + engine)
            completed = subprocess.run([program, str(path), str(target)],
                                       capture_output=True, text=True, timeout=300)
            if label in REFERENCE_STATE_LIMIT_LABELS and engine == "tantivy":
                assert completed.returncode != 0 and "RegexQueryError" in completed.stderr and "1000 states" in completed.stderr, completed.stderr
                reference_errors += 1
                continue
            if completed.returncode:
                raise RuntimeError(f"{engine} failed for {label}:\n"
                                   f"{completed.stdout}\n{completed.stderr}")
            results.append(read_results(target, len(rows), len(queries)))
        if label in REFERENCE_STATE_LIMIT_LABELS:
            compare_results(label, rows, queries, results[0], utf8_results(rows, queries),
                            ("native", "Unicode model"))
            print(f"{label}: native matches Unicode model; Tantivy rejects its automaton above 1000 states", flush=True)
        elif label == "bytes-oversized":
            # Characterize a source-confirmed incompatibility; never call this parity.
            model = key_results(rows, queries)
            truncated = key_results([[key[:TANTIVY_BYTE_LIMIT] for key in values]
                                      for values in rows], queries)
            compare_results(label, rows, queries, results[0], model, ("native", "byte model"))
            compare_results(label, rows, queries, results[1], truncated, ("tantivy", "truncation model"))
            divergent = sum(a != b for a, b in zip(model, truncated))
            assert divergent > 0, "length-limit characterization lost its negative cases"
            differences += divergent
            print(f"{label}: {divergent}/{len(queries)} expected Tantivy truncation differences; "
                  "native matches complete keys", flush=True)
        elif label in ("utf8-oversized", "utf8-prefix-oversized", "utf8-suffix-oversized", "utf8-contains-oversized", "utf8-like-oversized"):
            model = utf8_results(rows, queries)
            dropped = utf8_results([[key for key in values if len(key) <= TANTIVY_TEXT_LIMIT]
                                    for values in rows], queries)
            compare_results(label, rows, queries, results[0], model, ("native", "Unicode model"))
            compare_results(label, rows, queries, results[1], dropped, ("tantivy", "token-drop model"))
            divergent = sum(a != b for a, b in zip(model, dropped))
            assert divergent > 0, "token-length characterization lost its negative cases"
            differences += divergent
            print(f"{label}: {divergent}/{len(queries)} expected Tantivy token-drop differences; "
                  "native matches complete keys", flush=True)
        else:
            compare_results(label, rows, queries, *results, ("native", "tantivy"))
            if kind == 8:
                assert all(len(key) <= TANTIVY_BYTE_LIMIT for values in rows for key in values)
                compare_results(label, rows, queries, results[0], key_results(rows, queries),
                                ("engines", "byte model"))
            if kind == 9:
                assert all(len(key) <= TANTIVY_TEXT_LIMIT for values in rows for key in values)
                compare_results(label, rows, queries, results[0], utf8_results(rows, queries),
                                ("engines", "Unicode model"))
            print(f"{label}: {len(rows)} rows, {len(queries)} queries passed", flush=True)
        total += len(queries)
        count += 1
    if reference_errors:
        print(f"Checked {total} {args.family} queries across {count} fixtures; {differences} known "
              f"result differences and {reference_errors} known reference query errors remain.", flush=True)
    elif differences:
        print(f"Checked {total} {args.family} queries across {count} fixtures; "
              f"{differences} known length-limit result differences remain.", flush=True)
    else:
        print(f"All {total} {args.family} queries agree across {count} fixtures.", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--native", required=True)
    parser.add_argument("--tantivy", required=True)
    parser.add_argument("--work-dir", type=Path)
    parser.add_argument("--family", choices=("numeric", "bytes", "utf8", "prefix", "suffix", "contains", "like", "all"), default="numeric")
    args = parser.parse_args()
    if args.work_dir:
        args.work_dir.mkdir(parents=True, exist_ok=True)
        run(args, args.work_dir.resolve())
    else:
        with tempfile.TemporaryDirectory(prefix="avocet-numeric-") as temporary:
            run(args, Path(temporary))


if __name__ == "__main__":
    main()
